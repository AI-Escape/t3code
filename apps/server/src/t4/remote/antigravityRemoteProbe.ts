/**
 * t4 fork (AI-770): Batched `POST /antigravity/probe` reader for Antigravity `profileDirectory`
 * state on remote Session Boxes (replaces local `AntigravityChildWork` filesystem reads over 1 RTT).
 */
import type { AcpPromptBackgroundActivity } from "@t3tools/provider-acp/server/adapter";
import * as Effect from "effect/Effect";

import type { RemoteAntigravityProbePath } from "./RemoteProcessTransport.ts";
import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

const TRANSCRIPT_TAIL_BYTES = 262_144;
const NATIVE_ID_RE = /^[A-Za-z0-9-]{1,64}$/;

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
