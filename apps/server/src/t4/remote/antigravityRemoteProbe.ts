/**
 * t4 fork (AI-770): Batched `POST /antigravity/probe` reader for Antigravity `profileDirectory`
 * state on remote Session Boxes (replaces local `AntigravityChildWork` filesystem reads over 1 RTT).
 */
import type { AcpPromptBackgroundActivity } from "@t3tools/provider-acp/server/adapter";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type { RemoteAntigravityProbePath } from "./RemoteProcessTransport.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

const TRANSCRIPT_TAIL_BYTES = 262_144;
const NATIVE_ID_RE = /^[A-Za-z0-9-]{1,64}$/;
const SAFE_LOG_FILENAME_RE = /^[A-Za-z0-9._-]{1,160}$/;
const DEFAULT_MANAGED_HOOKS_PATH = "/defaults/antigravity-managed/hooks.json";
const PROFILE_PREP_TIMEOUT_MS = 15_000;

const RemoteAntigravityProfilePrepPayload = Schema.fromJsonString(
  Schema.Struct({
    geminiHome: Schema.String,
    logDir: Schema.NullOr(Schema.String),
    settingsJson: Schema.String,
    linkOAuthToken: Schema.Boolean,
    managedHooksPath: Schema.String,
  }),
);
const encodeRemoteProfilePrepPayload = Schema.encodeSync(RemoteAntigravityProfilePrepPayload);

const RemoteAntigravityProfilePrepOutput = Schema.fromJsonString(
  Schema.Struct({
    ok: Schema.Literal(true),
    tokenLinked: Schema.Boolean,
    profileMcpNames: Schema.Array(Schema.String),
  }),
);
const decodeRemoteProfilePrepOutput = Schema.decodeUnknownOption(
  RemoteAntigravityProfilePrepOutput,
);

const REMOTE_ANTIGRAVITY_PROFILE_PREP_SCRIPT = [
  'const fs = require("node:fs");',
  'const os = require("node:os");',
  'const path = require("node:path");',
  'const crypto = require("node:crypto");',
  'const input = JSON.parse(fs.readFileSync(0, "utf8"));',
  "const geminiHome = path.resolve(input.geminiHome);",
  'const acpDir = path.join(geminiHome, "antigravity-acp");',
  'const acpLogDir = path.join(acpDir, "log");',
  'const configDir = path.join(geminiHome, "config");',
  "const ensureDir = (dir, mode) => {",
  "  fs.mkdirSync(dir, { recursive: true, mode });",
  "  try { fs.chmodSync(dir, mode); } catch {}",
  "};",
  "ensureDir(geminiHome, 0o700);",
  "ensureDir(acpDir, 0o700);",
  "ensureDir(acpLogDir, 0o700);",
  "ensureDir(configDir, 0o700);",
  'if (typeof input.logDir === "string" && input.logDir.length > 0) {',
  "  const extraLogDir = path.resolve(input.logDir);",
  "  if (extraLogDir !== acpLogDir) ensureDir(extraLogDir, 0o700);",
  "}",
  "const lstatOrNull = (p) => { try { return fs.lstatSync(p); } catch { return null; } };",
  "const statOrNull = (p) => { try { return fs.statSync(p); } catch { return null; } };",
  "const writeFileAtomic = (dest, content, mode) => {",
  "  const existing = lstatOrNull(dest);",
  "  if (existing && existing.isFile()) {",
  '    try { if (fs.readFileSync(dest, "utf8") === content) { try { fs.chmodSync(dest, mode); } catch {} return; } } catch {}',
  "  }",
  "  const dir = path.dirname(dest);",
  "  fs.mkdirSync(dir, { recursive: true });",
  '  const tmp = path.join(dir, `.${path.basename(dest)}.t3-${process.pid}-${crypto.randomBytes(6).toString("hex")}`);',
  "  try {",
  "    fs.writeFileSync(tmp, content, { mode });",
  "    try { fs.chmodSync(tmp, mode); } catch {}",
  "    fs.renameSync(tmp, dest);",
  "  } catch (err) {",
  "    try { fs.unlinkSync(tmp); } catch {}",
  "    throw err;",
  "  }",
  "};",
  "const replaceSymlinkAtomic = (linkPath, target) => {",
  "  const existing = lstatOrNull(linkPath);",
  "  if (existing && existing.isSymbolicLink()) {",
  "    try { if (fs.readlinkSync(linkPath) === target) return; } catch {}",
  "  }",
  "  if (existing && existing.isDirectory()) return;",
  "  const dir = path.dirname(linkPath);",
  "  fs.mkdirSync(dir, { recursive: true });",
  '  const tmp = path.join(dir, `.${path.basename(linkPath)}.link-${process.pid}-${crypto.randomBytes(6).toString("hex")}`);',
  "  try {",
  "    fs.symlinkSync(target, tmp);",
  "    fs.renameSync(tmp, linkPath);",
  "  } catch (err) {",
  "    try { fs.unlinkSync(tmp); } catch {}",
  "    throw err;",
  "  }",
  "};",
  'writeFileAtomic(path.join(acpDir, "settings.json"), input.settingsJson, 0o600);',
  'const secretsDir = (process.env.T4_SECRETS_DIR || "").trim() || "/run/t4-secrets";',
  'const sharedMarker = path.join(acpDir, ".t4-shared-oauth");',
  'const tokenPath = path.join(acpDir, "antigravity-oauth-token");',
  "const isManagedSecretLink = (p) => {",
  "  const st = lstatOrNull(p);",
  "  if (!st || !st.isSymbolicLink()) return false;",
  "  try {",
  "    const target = path.resolve(path.dirname(p), fs.readlinkSync(p));",
  "    const resolvedSecrets = path.resolve(secretsDir);",
  "    return target === resolvedSecrets || target.startsWith(`${resolvedSecrets}${path.sep}`);",
  "  } catch { return false; }",
  "};",
  "let tokenLinked = false;",
  "if (input.linkOAuthToken) {",
  '  const privateMarker = path.join(acpDir, ".t4-private-oauth");',
  "  if (!lstatOrNull(privateMarker)) {",
  "    const candidates = [",
  '      path.join(secretsDir, "antigravity", "antigravity-oauth-token"),',
  '      path.join(secretsDir, "antigravity", "oauth-token"),',
  "    ];",
  "    const secretTarget = candidates.find((cand) => {",
  "      const st = statOrNull(cand);",
  "      return st !== null && st.isFile() && st.size > 0;",
  "    });",
  "    if (secretTarget) {",
  "      if (!lstatOrNull(sharedMarker)) {",
  '        try { fs.writeFileSync(sharedMarker, "", { mode: 0o600, flag: "wx" }); } catch {}',
  "      }",
  "      replaceSymlinkAtomic(tokenPath, secretTarget);",
  "      tokenLinked = true;",
  "    } else if (lstatOrNull(sharedMarker) || isManagedSecretLink(tokenPath)) {",
  "      const existingToken = lstatOrNull(tokenPath);",
  "      if (existingToken && (existingToken.isFile() || existingToken.isSymbolicLink())) {",
  "        try { fs.unlinkSync(tokenPath); } catch {}",
  "      }",
  "    }",
  "  }",
  "} else {",
  "  const hasSharedMarker = lstatOrNull(sharedMarker) !== null;",
  "  if (isManagedSecretLink(tokenPath)) {",
  "    try { fs.unlinkSync(tokenPath); } catch {}",
  "  } else if (hasSharedMarker) {",
  "    const existingToken = lstatOrNull(tokenPath);",
  "    if (existingToken && existingToken.isFile()) { try { fs.unlinkSync(tokenPath); } catch {} }",
  "  }",
  "  if (hasSharedMarker) { try { fs.unlinkSync(sharedMarker); } catch {} }",
  "}",
  'if (typeof input.managedHooksPath === "string" && input.managedHooksPath.length > 0) {',
  "  const hooksSrc = statOrNull(input.managedHooksPath);",
  '  const hooksDest = path.join(configDir, "hooks.json");',
  "  if (hooksSrc && hooksSrc.isFile() && !lstatOrNull(hooksDest)) {",
  "    replaceSymlinkAtomic(hooksDest, input.managedHooksPath);",
  "  }",
  "}",
  'const remoteHome = (process.env.HOME || "").trim() || os.homedir();',
  'const userGemini = path.join(remoteHome, ".gemini");',
  'const userSkillDirs = [path.join(userGemini, "config", "skills"), path.join(userGemini, "skills")];',
  'const userSkillsJson = path.join(userGemini, "config", "skills.json");',
  'const profileSkillsJson = path.join(configDir, "skills.json");',
  "const configDirStat = lstatOrNull(configDir);",
  "if (!configDirStat || !configDirStat.isSymbolicLink()) {",
  "  const skillEntries = userSkillDirs",
  "    .filter((d) => { const st = statOrNull(d); return st !== null && st.isDirectory(); })",
  "    .map((d) => ({ path: d }));",
  "  const userSkillsStat = statOrNull(userSkillsJson);",
  "  const inherits = userSkillsStat && userSkillsStat.isFile() ? [{ path: userSkillsJson }] : [];",
  "  if ((skillEntries.length > 0 || inherits.length > 0) && !lstatOrNull(profileSkillsJson)) {",
  "    const body = JSON.stringify({",
  "      ...(inherits.length > 0 ? { inherits } : {}),",
  "      ...(skillEntries.length > 0 ? { entries: skillEntries } : {}),",
  '    }) + "\\n";',
  "    writeFileAtomic(profileSkillsJson, body, 0o644);",
  "  }",
  "}",
  'for (const segs of [["AGENTS.md"], ["GEMINI.md"], ["config", "mcp_config.json"], ["config", "rules"]]) {',
  "  const target = path.join(userGemini, ...segs);",
  "  const link = path.join(geminiHome, ...segs);",
  "  const parentDir = path.dirname(link);",
  "  const parentStat = lstatOrNull(parentDir);",
  "  if (parentDir !== geminiHome && parentStat && parentStat.isSymbolicLink()) continue;",
  "  if (!statOrNull(target)) continue;",
  "  const existing = lstatOrNull(link);",
  "  if (existing) {",
  "    if (existing.isSymbolicLink()) continue;",
  "    if (existing.isFile() && existing.size === 0) { try { fs.unlinkSync(link); } catch { continue; } }",
  "    else if (existing.isDirectory()) { try { fs.rmdirSync(link); } catch { continue; } }",
  "    else continue;",
  "  }",
  "  fs.mkdirSync(parentDir, { recursive: true });",
  "  try { fs.symlinkSync(target, link); } catch {}",
  "}",
  "const profileMcpNames = [];",
  "try {",
  '  const raw = fs.readFileSync(path.join(configDir, "mcp_config.json"), "utf8");',
  "  const parsed = JSON.parse(raw);",
  '  if (parsed && typeof parsed === "object" && parsed.mcpServers && typeof parsed.mcpServers === "object") {',
  "    for (const [name, cfg] of Object.entries(parsed.mcpServers)) {",
  '      if (!cfg || typeof cfg !== "object" || cfg.disabled !== true) profileMcpNames.push(name);',
  "    }",
  "  }",
  "} catch {}",
  'process.stdout.write(JSON.stringify({ ok: true, tokenLinked, profileMcpNames }) + "\\n");',
].join("\n");

interface RemoteTranscriptStep {
  readonly type?: string;
  readonly status?: string;
  readonly content?: string;
  readonly model?: string;
  readonly tool_calls?: ReadonlyArray<{ readonly name?: string }>;
}

interface RemoteSwarmRoster {
  readonly members?: ReadonlyArray<{
    readonly conversationId?: string;
    readonly state?: string;
    readonly working?: boolean;
    readonly killed?: boolean;
    readonly stopped?: boolean;
  }>;
}

function parseSwarmRoster(content: string | undefined): RemoteSwarmRoster | null {
  if (!content) return null;
  try {
    const parsed = JSON.parse(content) as RemoteSwarmRoster;
    return typeof parsed === "object" && parsed !== null ? parsed : null;
  } catch {
    return null;
  }
}

function parseLastTranscriptStep(content: string | undefined): RemoteTranscriptStep | undefined {
  if (!content) return undefined;
  const lines = content.split("\n");
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i]?.trim();
    if (!line) continue;
    try {
      const parsed = JSON.parse(line) as RemoteTranscriptStep;
      if (typeof parsed === "object" && parsed !== null) return parsed;
    } catch {
      // Partial first line from tail slice; skip.
    }
  }
  return undefined;
}

function parseExecutedModel(content: string | undefined): string | undefined {
  if (!content) return undefined;
  const lines = content.split("\n");
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i]?.trim();
    if (!line) continue;
    try {
      const parsed = JSON.parse(line) as { model?: unknown; payload?: { model?: unknown } };
      const model =
        typeof parsed.model === "string"
          ? parsed.model
          : typeof parsed.payload?.model === "string"
            ? parsed.payload.model
            : undefined;
      if (model && model.trim().length > 0) return model.trim();
    } catch {
      // Skip non-JSON or partial line.
    }
  }
  return undefined;
}

export const probeAntigravityPendingReply = Effect.fn("t4.antigravityRemoteProbe.pendingReply")(
  function* (
    manager: T4SessionBoxManager.T4SessionBoxManager["Service"],
    box: T4SessionBoxRow,
    profileDirectory: string,
    sessionId: string,
  ): Effect.fn.Return<boolean> {
    if (!NATIVE_ID_RE.test(sessionId)) return false;
    const paths: ReadonlyArray<RemoteAntigravityProbePath> = [
      {
        kind: "readdir",
        rel: ["antigravity-acp", "brain", sessionId, ".system_generated", "messages"],
      },
      {
        kind: "readFile",
        rel: [
          "antigravity-acp",
          "brain",
          sessionId,
          ".system_generated",
          "logs",
          "transcript.jsonl",
        ],
        tailBytes: TRANSCRIPT_TAIL_BYTES,
      },
    ];
    const results = yield* manager
      .antigravityProbe(box, { profileDirectory, paths })
      .pipe(Effect.orElseSucceed(() => null));
    if (results === null) return false;
    const messagesEntry = results[0];
    if (
      messagesEntry?.ok &&
      Array.isArray(messagesEntry.entries) &&
      messagesEntry.entries.some((name) => name.endsWith(".json") && !name.startsWith("."))
    ) {
      return true;
    }
    const transcriptEntry = results[1];
    const lastStep = transcriptEntry?.ok
      ? parseLastTranscriptStep(transcriptEntry.content)
      : undefined;
    if (lastStep === undefined) return false;
    const status = lastStep.status?.trim().toUpperCase() ?? "";
    if (status === "RUNNING" || status === "IN_PROGRESS" || status === "PENDING") return true;
    if (
      lastStep.type === "PLANNER_RESPONSE" &&
      status !== "ERROR" &&
      status !== "CANCELLED" &&
      (lastStep.tool_calls?.some((c) => c.name !== "swarm_wait") ?? false)
    ) {
      return true;
    }
    return false;
  },
);

export const probeAntigravityExecutedModel = Effect.fn("t4.antigravityRemoteProbe.executedModel")(
  function* (
    manager: T4SessionBoxManager.T4SessionBoxManager["Service"],
    box: T4SessionBoxRow,
    profileDirectory: string,
    sessionId: string,
  ): Effect.fn.Return<string | undefined> {
    if (!NATIVE_ID_RE.test(sessionId)) return undefined;
    const results = yield* manager
      .antigravityProbe(box, {
        profileDirectory,
        paths: [
          {
            kind: "readFile",
            rel: [
              "antigravity-acp",
              "brain",
              sessionId,
              ".system_generated",
              "logs",
              "transcript.jsonl",
            ],
            tailBytes: TRANSCRIPT_TAIL_BYTES,
          },
        ],
      })
      .pipe(Effect.orElseSucceed(() => null));
    const entry = results?.[0];
    return entry?.ok ? parseExecutedModel(entry.content) : undefined;
  },
);

export const probeAntigravityChildrenAtWork = Effect.fn("t4.antigravityRemoteProbe.childrenAtWork")(
  function* (
    manager: T4SessionBoxManager.T4SessionBoxManager["Service"],
    box: T4SessionBoxRow,
    profileDirectory: string,
    rootSessionId: string,
    toolCallIds: ReadonlyArray<string>,
  ): Effect.fn.Return<{
    readonly atWork: ReadonlyArray<string>;
    readonly parked: ReadonlyArray<string>;
    readonly ended: ReadonlyArray<string>;
  }> {
    const empty = { atWork: [], parked: [], ended: [] };
    if (!NATIVE_ID_RE.test(rootSessionId) || toolCallIds.length === 0) return empty;
    const results = yield* manager
      .antigravityProbe(box, {
        profileDirectory,
        paths: [
          {
            kind: "readdir",
            rel: ["antigravity-acp", "brain", rootSessionId, ".system_generated", "subagents"],
          },
          {
            kind: "readFile",
            rel: [
              "antigravity-acp",
              "brain",
              rootSessionId,
              ".system_generated",
              "swarm",
              "roster.json",
            ],
            tailBytes: TRANSCRIPT_TAIL_BYTES,
          },
        ],
      })
      .pipe(Effect.orElseSucceed(() => null));
    if (results === null) return empty;
    const rosterItem = results[1];
    const parsed = rosterItem?.ok ? parseSwarmRoster(rosterItem.content) : null;
    if (parsed === null) return empty;
    const members = Array.isArray(parsed.members) ? parsed.members : [];
    const atWork: Array<string> = [];
    const parked: Array<string> = [];
    const ended: Array<string> = [];
    for (const id of toolCallIds) {
      const convId = id.startsWith("swarm:") ? id.slice(6) : id;
      const member = members.find((m) => m.conversationId === convId);
      if (!member) continue;
      if (
        member.killed ||
        member.stopped ||
        member.state === "killed" ||
        member.state === "stopped"
      ) {
        ended.push(id);
      } else if (member.working || member.state === "working") {
        atWork.push(id);
      } else {
        parked.push(id);
      }
    }
    return { atWork, parked, ended };
  },
);

export const probeAntigravityBackgroundActivity = Effect.fn(
  "t4.antigravityRemoteProbe.backgroundActivity",
)(function* (
  manager: T4SessionBoxManager.T4SessionBoxManager["Service"],
  box: T4SessionBoxRow,
  profileDirectory: string,
  rootSessionId: string,
): Effect.fn.Return<AcpPromptBackgroundActivity | undefined> {
  if (!NATIVE_ID_RE.test(rootSessionId)) return undefined;
  const results = yield* manager
    .antigravityProbe(box, {
      profileDirectory,
      paths: [
        {
          kind: "readFile",
          rel: [
            "antigravity-acp",
            "brain",
            rootSessionId,
            ".system_generated",
            "swarm",
            "roster.json",
          ],
          tailBytes: TRANSCRIPT_TAIL_BYTES,
        },
      ],
    })
    .pipe(Effect.orElseSucceed(() => null));
  const rosterItem = results?.[0];
  const parsed = rosterItem?.ok ? parseSwarmRoster(rosterItem.content) : null;
  if (parsed === null) return undefined;
  const members = Array.isArray(parsed.members) ? parsed.members : [];
  const working = members.filter(
    (m) => !m.killed && !m.stopped && (m.working === true || m.state === "working"),
  );
  if (working.length === 0) return undefined;
  return {
    holdsDeadline: true,
    progressTokens: working.map((m) => m.conversationId ?? "worker"),
  };
});

export const probeAntigravityLogTail = Effect.fn("t4.antigravityRemoteProbe.logTail")(function* (
  manager: T4SessionBoxManager.T4SessionBoxManager["Service"],
  box: T4SessionBoxRow,
  profileDirectory: string,
  logFileName: string,
): Effect.fn.Return<string | undefined> {
  if (!SAFE_LOG_FILENAME_RE.test(logFileName)) return undefined;
  const results = yield* manager
    .antigravityProbe(box, {
      profileDirectory,
      paths: [
        {
          kind: "readFile",
          rel: ["antigravity-acp", "log", logFileName],
          tailBytes: TRANSCRIPT_TAIL_BYTES,
        },
      ],
    })
    .pipe(Effect.orElseSucceed(() => null));
  const entry = results?.[0];
  return entry?.ok ? entry.content : undefined;
});

export interface PrepareRemoteAntigravityProfileInput {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly ready: T4SessionBoxManager.ReadySessionBox;
  readonly geminiHome: string;
  readonly logDir?: string | null;
  readonly settingsJson: string;
  readonly linkOAuthToken: boolean;
  readonly managedHooksPath?: string;
}

export interface PrepareRemoteAntigravityProfileResult {
  readonly tokenLinked: boolean;
  readonly profileMcpNames: ReadonlyArray<string>;
}

/**
 * Idempotently prepares `<geminiHome>` on an EC2 Session Box before spawning remote `agy acp`:
 * creates `0700` profile/log/config dirs, writes non-secret `settings.json`, symlinks the OAuth
 * token from `/run/t4-secrets/antigravity/` (never exposing token bytes), and links hooks/config.
 */
export const prepareRemoteAntigravityProfile = Effect.fn(
  "t4.antigravityRemoteProbe.prepareProfile",
)(function* (
  input: PrepareRemoteAntigravityProfileInput,
): Effect.fn.Return<PrepareRemoteAntigravityProfileResult, T4SessionBoxManager.T4SessionBoxError> {
  const payload = encodeRemoteProfilePrepPayload({
    geminiHome: input.geminiHome,
    logDir: input.logDir ?? null,
    settingsJson: input.settingsJson,
    linkOAuthToken: input.linkOAuthToken,
    managedHooksPath: input.managedHooksPath ?? DEFAULT_MANAGED_HOOKS_PATH,
  });
  const result = yield* input.manager.runCommand(input.ready.box.boxId, {
    command: "node",
    args: ["-e", REMOTE_ANTIGRAVITY_PROFILE_PREP_SCRIPT],
    cwd: input.ready.box.worktreePath,
    cgroup: "work",
    stdin: payload,
    timeoutMs: PROFILE_PREP_TIMEOUT_MS,
    wakeIfStopped: false,
  });
  if (result === null || result.timedOut || result.code !== 0) {
    const stderrSummary = (result?.stderr ?? "").trim().slice(0, 240);
    return yield* new T4SessionBoxManager.T4SessionBoxError({
      operation: "antigravity-profile-prep",
      boxId: input.ready.box.boxId,
      reason:
        result === null
          ? "session box unavailable"
          : result.timedOut
            ? "remote profile prep timed out"
            : `remote profile prep exited ${String(result.code)}${stderrSummary ? `: ${stderrSummary}` : ""}`,
    });
  }
  const parsed = decodeRemoteProfilePrepOutput(result.stdout.trim());
  if (Option.isNone(parsed)) {
    return yield* new T4SessionBoxManager.T4SessionBoxError({
      operation: "antigravity-profile-prep",
      boxId: input.ready.box.boxId,
      reason: "remote profile prep returned invalid output",
    });
  }
  return {
    tokenLinked: parsed.value.tokenLinked,
    profileMcpNames: parsed.value.profileMcpNames,
  };
});
