// oxlint-disable effecttsgo/node-builtin-import -- tests run real hook scripts in a temp folder.
// oxlint-disable effecttsgo/process-env-in-effect -- Plan gate toggles and hook paths come from env.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, expect, it } from "@effect/vitest";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { PROVIDER_STOP_REASON_SIGNAL } from "@t3tools/provider-core/server/subagentProjection";
import {
  ClaudeSettings,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  RunAttemptId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type OrchestrationV2UserInputQuestion,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import { FetchHttpClient } from "effect/http";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";
import { vi } from "vite-plus/test";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as McpSessionRegistryTestkit from "../mcp/McpSessionRegistry.testkit.ts";
import * as ClaudeAdapter from "../orchestration-v2/Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderEventIngestor from "../orchestration-v2/ProviderEventIngestor.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import { layerNoTaskFolders } from "../../testkit/ProviderTurnStartFixtures.ts";
import * as RuntimeLayer from "../orchestration-v2/runtimeLayer.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { useLauncher } from "./launchProcess.testkit.ts";
import * as T4 from "./layer.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import { assembleQuestionBrief } from "./questionBrief.ts";
import { QUESTION_HELD_NOTE } from "./questionsAsMessages.ts";
import { userWords } from "./T4ThreadContext.ts";

const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});

const withEnv = <A, E, R>(
  overrides: Readonly<Record<string, string | undefined>>,
  effect: Effect.Effect<A, E, R>,
) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const previous = new Map<string, string | undefined>();
      for (const [key, value] of Object.entries(overrides)) {
        previous.set(key, process.env[key]);
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
      return previous;
    }),
    () => effect,
    (previous) =>
      Effect.sync(() => {
        for (const [key, value] of previous) {
          if (value === undefined) delete process.env[key];
          else process.env[key] = value;
        }
      }),
  );

const makeHookScript = (dir: string, name: string, source: string): string => {
  const file = NodePath.join(dir, name);
  NodeFS.writeFileSync(file, source, "utf8");
  NodeFS.chmodSync(file, 0o755);
  return file;
};

const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;

const driver = ProviderDriverKind.make("codex");
const orchestrationAdapter = {
  instanceId: modelSelection.instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("sessions are not used in plan brief gate tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const codexProviderInstance = {
  instanceId: modelSelection.instanceId,
  driverKind: driver,
  continuationIdentity: { driverKind: driver, continuationKey: "codex:test" },
  displayName: "Codex test",
  enabled: true,
  snapshot: { getSnapshot: Effect.succeed({}) } as unknown as ProviderInstance["snapshot"],
  orchestrationAdapter,
  textGeneration: {} as ProviderInstance["textGeneration"],
} satisfies ProviderInstance;

const claudeInstanceId = ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID;
const claudeProviderInstance = {
  ...codexProviderInstance,
  instanceId: claudeInstanceId,
  driverKind: ClaudeAdapter.CLAUDE_PROVIDER,
  continuationIdentity: {
    driverKind: ClaudeAdapter.CLAUDE_PROVIDER,
    continuationKey: "claude:test",
  },
  displayName: "Claude test",
  orchestrationAdapter: {
    ...orchestrationAdapter,
    instanceId: claudeInstanceId,
    driver: ClaudeAdapter.CLAUDE_PROVIDER,
  },
} satisfies ProviderInstance;

const layerPlatformTest = Layer.mergeAll(
  Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
    runForThread: () => Effect.succeed({ status: "no-script" }),
  }),
  Layer.mergeAll(NodeServices.layer, NodeCrypto.layer),
  Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
    resolveLink: () => Effect.die("unused title link"),
  }),
);

const layerServerConfig = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-plan-brief-gate-",
});

const layerVcsDriverRegistryTest = VcsDriverRegistry.layer.pipe(
  Layer.provide(VcsProcess.layer),
  Layer.provide(layerServerConfig),
  Layer.provide(layerPlatformTest),
);

const layerCheckpointStoreTest = CheckpointStore.layer.pipe(
  Layer.provide(layerVcsDriverRegistryTest),
);

const layerGitWorkflowTest = Layer.merge(
  Layer.mock(GitWorkflow.GitWorkflowService)({
    pruneWorktrees: () => Effect.void,
    createWorktree: () => Effect.succeed({} as never),
  }),
  layerNoTaskFolders,
);

const layerProjectServiceTest = Layer.mock(ProjectService.ProjectService)({
  getById: () => Effect.succeedNone,
});

const layerTestProviderInstanceRegistry = Layer.merge(
  ModelManifest.layerTest,
  Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
    getInstance: (instanceId) =>
      Effect.succeed(
        [codexProviderInstance, claudeProviderInstance].find(
          (instance) => instance.instanceId === instanceId,
        ),
      ),
    listInstances: Effect.succeed([codexProviderInstance, claudeProviderInstance]),
    listUnavailable: Effect.succeed([]),
    streamChanges: Stream.empty,
    subscribeChanges: Effect.never,
  }),
);

const makeTestLayer = () =>
  Layer.mergeAll(
    RuntimeLayer.layer,
    RuntimeLayer.layerEventSink,
    ProviderEventIngestor.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          RuntimeLayer.layerEventSink,
          IdAllocator.layer,
          ProjectionStore.layer,
          ThreadCommandExecutor.layer,
          GitVcsDriver.layer,
          T4PlanBriefGate.layer,
        ),
      ),
    ),
    ProjectStore.layer,
    ProjectionStore.layer,
    EffectOutbox.layer,
    IdAllocator.layer,
  ).pipe(
    Layer.provideMerge(T4.layerPlanBriefHold),
    Layer.provide(McpSessionRegistryTestkit.layer),
    Layer.provideMerge(McpProviderSessions.layer),
    Layer.provide(SqlitePersistence.layerMemory),
    Layer.provide(layerCheckpointStoreTest),
    Layer.provide(layerServerConfig),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provide(layerTestProviderInstanceRegistry),
    Layer.provide(layerGitWorkflowTest),
    Layer.provide(layerProjectServiceTest),
    Layer.provide(FetchHttpClient.layer),
    Layer.provideMerge(layerPlatformTest),
  );

const planQuestion = (
  extra: Partial<OrchestrationV2UserInputQuestion> = {},
): OrchestrationV2UserInputQuestion => ({
  id: "q-plan",
  header: "Plan",
  question: "Approve this Plan?",
  options: [
    {
      label: "Approve (Recommended)",
      description: "Proceed with option A.",
      preview: "![option A](/t3/worktrees/usa-rs/option-a.png)",
    },
    { label: "Changes needed", description: "Revise before building." },
  ],
  allowCustomAnswer: true,
  ...extra,
});

const awaitDomainEvent = (
  eventSink: EventSink.EventSinkV2["Service"],
  afterSequence: number,
  predicate: (event: OrchestrationV2DomainEvent) => boolean,
) =>
  eventSink.stream({ afterSequence }).pipe(
    Stream.filter((stored) => predicate(stored.event)),
    Stream.runHead,
  );

describe("t4 USA-RS Plan brief gate (AI-552)", () => {
  const { startedHere } = useLauncher();

  it("holds only USA-RS cards containing a Plan header", () => {
    const plan = [{ header: "Plan" }];
    const mixed = [{ header: "Question" }, { header: " plan " }];
    const nonPlan = [{ header: "Question" }, { header: "UI" }];

    expect(T4PlanBriefGate.shouldHoldPlanCard(plan, { T4_LABEL: "t4-usa-rs" })).toBe(true);
    expect(T4PlanBriefGate.shouldHoldPlanCard(mixed, { T4_CLIENT: "usa-rs" })).toBe(true);
    expect(
      T4PlanBriefGate.shouldHoldPlanCard(plan, { T4_LABEL: "t4-ai-escape", T4_CLIENT: "usa-rs" }),
    ).toBe(true);
    expect(
      T4PlanBriefGate.shouldHoldPlanCard(plan, { T4_LABEL: "t4-usa-rs", T4_CLIENT: "ai-escape" }),
    ).toBe(false);
    expect(T4PlanBriefGate.shouldHoldPlanCard(nonPlan, { T4_LABEL: "t4-usa-rs" })).toBe(false);
    expect(T4PlanBriefGate.shouldHoldPlanCard(plan, { T4_LABEL: "t4-ai-escape" })).toBe(false);
    expect(T4PlanBriefGate.shouldHoldPlanCard(plan, {})).toBe(false);
  });

  it("formats a non-impersonating repair notice ignored by userWords", () => {
    const notice = T4PlanBriefGate.formatPlanBriefRepairNotice(
      "Run `ui-proof preflight` before sending.",
    );
    expect(notice).toContain("(From t4, not the user)");
    expect(notice).toContain("not posted to the user");
    expect(notice).toContain("not the user's answer");
    expect(notice).toContain("Run `ui-proof preflight` before sending.");
    expect(
      userWords({
        type: "user_message",
        createdBy: "system",
        messageId: T4PlanBriefGate.planBriefRepairMessageId(RuntimeRequestId.make("req-1"), 1),
        text: notice,
      }),
    ).toBeUndefined();
    expect(
      userWords({
        type: "user_message",
        createdBy: "user",
        messageId: "msg-1",
        text: notice,
      }),
    ).toBeUndefined();
    expect(
      T4PlanBriefGate.parsePlanBriefRepairAttempt(
        T4PlanBriefGate.planBriefRepairMessageId(RuntimeRequestId.make("req-1"), 2),
      ),
    ).toBe(2);
    expect(T4PlanBriefGate.parsePlanBriefRepairAttempt("msg-user")).toBe(0);
  });

  it.live(
    "passes exact t4_plan_brief payload incl option previews and fails closed on errors/timeout",
    () =>
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-plan-brief-hook-"));
        try {
          const seenPath = NodePath.join(dir, "seen.json");
          const gateScript = makeHookScript(
            dir,
            "claude-ui-gate",
            `#!/usr/bin/env node
const fs = require("node:fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.writeFileSync(${JSON.stringify(seenPath)}, JSON.stringify({
  threadEnv: process.env.T3CODE_THREAD_ID ?? null,
  input,
}));
const texts = [
  input.tool_input.brief,
  ...input.tool_input.questions.flatMap((q) => [
    q.question,
    ...(q.options ?? []).flatMap((o) => [o.label ?? "", o.description ?? "", o.preview ?? ""]),
  ]),
];
if (texts.some((t) => /!\\[[^\\]]*\\]\\(/.test(t))) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: "deny",
      permissionDecisionReason: "Mockup requires passing ui-proof preflight.",
    },
  }));
}
`,
          );

          // Text-only Plan passes the hook.
          const textOnly = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-1",
            cwd: "/t3/worktrees/usa-1",
            questions: [
              {
                id: "q1",
                header: "Plan",
                question: "Approve backend migration plan?",
                options: [{ label: "Approve", description: "Run migration." }],
              },
            ],
            brief: "Plain text plan with no images.",
            env: { ...process.env, T4_CODEX_ASK_GUARD: `/tmp/other,${gateScript}` },
          });
          expect(textOnly).toEqual({ decision: "allow" });
          const recorded = JSON.parse(NodeFS.readFileSync(seenPath, "utf8"));
          expect(recorded).toEqual({
            threadEnv: "t4-thread-1",
            input: {
              hook_event_name: "PreToolUse",
              tool_name: "t4_plan_brief",
              session_id: "t4-thread-1",
              cwd: "/t3/worktrees/usa-1",
              tool_input: {
                questions: [
                  {
                    question: "Approve backend migration plan?",
                    header: "Plan",
                    options: [{ label: "Approve", description: "Run migration." }],
                  },
                ],
                brief: "Plain text plan with no images.",
              },
            },
          });

          // Option preview image triggers refusal even with text-only brief.
          const previewRefused = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-2",
            cwd: "/t3/worktrees/usa-2",
            questions: [planQuestion()],
            brief: "See option preview.",
            env: { ...process.env, T4_PLAN_BRIEF_GUARD: gateScript },
          });
          expect(previewRefused).toEqual({
            decision: "deny",
            kind: "refusal",
            reason: "Mockup requires passing ui-proof preflight.",
          });
          const recordedPreview = JSON.parse(NodeFS.readFileSync(seenPath, "utf8"));
          expect(recordedPreview.input.tool_input.questions[0].options[0].preview).toBe(
            "![option A](/t3/worktrees/usa-rs/option-a.png)",
          );

          // Non-zero exit fails closed.
          const exitFailScript = makeHookScript(dir, "exit-fail", "#!/bin/sh\nexit 2\n");
          const exitFail = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-3",
            cwd: "/t3/worktrees/usa-3",
            questions: [planQuestion()],
            brief: "Plan",
            env: { ...process.env, T4_PLAN_BRIEF_GUARD: exitFailScript },
          });
          expect(exitFail.decision).toBe("deny");
          if (exitFail.decision === "deny") {
            expect(exitFail.kind).toBe("error");
            expect(exitFail.reason).toContain("exit 2");
          }

          // Timeout kills child and fails closed.
          const slowScript = makeHookScript(dir, "slow", "#!/bin/sh\nsleep 10\n");
          const timedOut = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-4",
            cwd: "/t3/worktrees/usa-4",
            questions: [planQuestion()],
            brief: "Plan",
            env: { ...process.env, T4_PLAN_BRIEF_GUARD: slowScript },
            timeoutMs: 120,
          });
          expect(timedOut.decision).toBe("deny");
          if (timedOut.decision === "deny") {
            expect(timedOut.kind).toBe("error");
            expect(timedOut.reason).toContain("timed out");
          }

          // Missing binary fails closed.
          const missing = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-5",
            cwd: "/t3/worktrees/usa-5",
            questions: [planQuestion()],
            brief: "Plan",
            env: { ...process.env, T4_PLAN_BRIEF_GUARD: NodePath.join(dir, "does-not-exist") },
          });
          expect(missing.decision).toBe("deny");
          if (missing.decision === "deny") {
            expect(missing.kind).toBe("error");
          }

          // Invalid JSON stdout on exit 0 fails closed.
          const badJsonScript = makeHookScript(dir, "bad-json", "#!/bin/sh\nprintf 'not-json'\n");
          const badJson = yield* T4PlanBriefGate.planBriefGuard({
            threadId: "t4-thread-6",
            cwd: "/t3/worktrees/usa-6",
            questions: [planQuestion()],
            brief: "Plan",
            env: { ...process.env, T4_PLAN_BRIEF_GUARD: badJsonScript },
          });
          expect(badJson.decision).toBe("deny");
          if (badJson.decision === "deny") {
            expect(badJson.kind).toBe("error");
          }
          expect(startedHere(dir)).toEqual([]);
        } finally {
          NodeFS.rmSync(dir, { recursive: true, force: true });
        }
      }),
  );

  it.live(
    "MCP path holds USA-RS Plan until turn completes, verifies complete brief, replaces old card, and supports retry + loop cap",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-plan-mcp-flow-"));
          const callsFile = NodePath.join(dir, "calls.jsonl");
          const hookScript = makeHookScript(
            dir,
            "claude-ui-gate",
            `#!/usr/bin/env node
const fs = require("node:fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.appendFileSync(${JSON.stringify(callsFile)}, JSON.stringify(input) + "\\n");
if (input.tool_input.brief.includes("UNVERIFIED_MOCKUP")) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: "deny",
      permissionDecisionReason: "Fix and rerun ui-proof preflight for UNVERIFIED_MOCKUP.",
    },
  }));
}
`,
          );

          yield* withEnv(
            {
              T4_LABEL: "t4-usa-rs",
              T4_CLIENT: undefined,
              T4_PLAN_BRIEF_GUARD: hookScript,
            },
            Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const eventSink = yield* EventSink.EventSinkV2;
              const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
              const threadId = ThreadId.make("t4-usa-rs-mcp-plan");
              const projectId = ProjectId.make("project-usa-rs");
              const worktreePath = "/t3/worktrees/usa-552";

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("plan-mcp-create"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                projectId,
                title: "USA-552 plan check",
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "fix/usa-552",
                worktreePath,
              });

              // Seed an existing open message-mode card that must stay open if the new Plan fails.
              const seedAt = DateTime.makeUnsafe(1_700_000_000_000);
              const existingRequestId = RuntimeRequestId.make("req-existing-open");
              const existingNodeId = NodeId.make("node-existing-open");
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("seed-existing-node"),
                    type: "node.updated",
                    threadId,
                    occurredAt: seedAt,
                    payload: {
                      id: existingNodeId,
                      threadId,
                      runId: null,
                      parentNodeId: null,
                      rootNodeId: existingNodeId,
                      kind: "user_input_request",
                      status: "waiting",
                      countsForRun: false,
                      providerThreadId: null,
                      providerTurnId: null,
                      nativeItemRef: null,
                      runtimeRequestId: existingRequestId,
                      checkpointScopeId: null,
                      startedAt: seedAt,
                      completedAt: null,
                    },
                  },
                  {
                    id: EventId.make("seed-existing-req"),
                    type: "runtime-request.updated",
                    threadId,
                    nodeId: existingNodeId,
                    occurredAt: seedAt,
                    payload: {
                      id: existingRequestId,
                      nodeId: existingNodeId,
                      providerTurnId: null,
                      nativeRequestRef: null,
                      kind: "user_input",
                      status: "pending",
                      responseCapability: { type: "message" },
                      createdAt: seedAt,
                      resolvedAt: null,
                    },
                  },
                  {
                    id: EventId.make("seed-existing-item"),
                    type: "turn-item.updated",
                    threadId,
                    nodeId: existingNodeId,
                    occurredAt: seedAt,
                    payload: {
                      id: TurnItemId.make("item-existing-open"),
                      threadId,
                      runId: null,
                      nodeId: existingNodeId,
                      providerThreadId: null,
                      providerTurnId: null,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal: 1,
                      status: "waiting",
                      title: null,
                      startedAt: seedAt,
                      completedAt: null,
                      updatedAt: seedAt,
                      type: "user_input_request",
                      requestId: existingRequestId,
                      questions: [
                        {
                          id: "old",
                          header: "Question",
                          question: "Keep existing card?",
                          options: [{ label: "Yes", description: "Yes" }],
                        },
                      ],
                      responseMode: "message",
                    },
                  },
                ],
              });

              // Start Run 1 (user prompt).
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("plan-mcp-run1-msg"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                messageId: MessageId.make("msg-user-run1"),
                text: "Propose a layout plan.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });
              const proj1 = yield* orchestrator.getThreadProjection(threadId);
              const run1 = proj1.runs[0]!;
              const providerThread = proj1.providerThreads[0]!;
              const mcpCredentialId = "cred-usa-rs-mcp";
              const ownership = vi
                .spyOn(sessions, "ownsMcpCredential")
                .mockImplementation((input) =>
                  Effect.succeed(
                    input.threadId === threadId && input.mcpCredentialId === mcpCredentialId,
                  ),
                );
              yield* Effect.addFinalizer(() => Effect.sync(() => ownership.mockRestore()));

              const tRun1Start = DateTime.makeUnsafe(1_700_000_010_000);
              const turn1 = {
                id: ProviderTurnId.make("turn-run1"),
                providerThreadId: providerThread.id,
                nodeId: run1.rootNodeId!,
                runAttemptId: run1.activeAttemptId,
                nativeTurnRef: null,
                ordinal: 1,
                status: "running" as const,
                startedAt: tRun1Start,
                completedAt: null,
              };
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run1-running"),
                    type: "run.updated",
                    threadId,
                    runId: run1.id,
                    occurredAt: tRun1Start,
                    payload: { ...run1, status: "running", startedAt: tRun1Start },
                  },
                  {
                    id: EventId.make("run1-turn"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run1.id,
                    occurredAt: tRun1Start,
                    payload: turn1,
                  },
                ],
              });

              // Agent asks a Plan card -> must be HELD, NOT exposed, and existing card NOT cancelled.
              yield* orchestrator.dispatch({
                type: "runtime-request.ask",
                commandId: CommandId.make("plan-mcp-ask1"),
                threadId,
                mcpCredentialId,
                questions: [planQuestion()],
              });
              const midRun1 = yield* orchestrator.getThreadProjection(threadId);
              assert.deepEqual(
                midRun1.runtimeRequests.map((r) => [r.id, r.status]),
                [[existingRequestId, "pending"]],
              );

              // Agent writes final reply containing UNVERIFIED_MOCKUP and finishes Run 1 -> hook denies.
              const seqBeforeRun1End = yield* eventSink.latestSequence();
              const repairNoticeFiber = yield* awaitDomainEvent(
                eventSink,
                seqBeforeRun1End,
                (event) =>
                  event.type === "message.updated" &&
                  event.threadId === threadId &&
                  event.payload.id.startsWith("message:t4-plan-brief-refusal:a1:"),
              ).pipe(Effect.forkScoped);

              const tRun1Reply = DateTime.makeUnsafe(
                DateTime.toEpochMillis(yield* DateTime.now) + 100,
              );
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run1-final-reply"),
                    type: "message.updated",
                    threadId,
                    runId: run1.id,
                    occurredAt: tRun1Reply,
                    payload: {
                      id: MessageId.make("msg-run1-brief"),
                      threadId,
                      runId: run1.id,
                      nodeId: run1.rootNodeId!,
                      role: "assistant",
                      text: "Here is the Plan with UNVERIFIED_MOCKUP ![m](/tmp/a.png).",
                      attachments: [],
                      streaming: false,
                      createdAt: tRun1Reply,
                      updatedAt: tRun1Reply,
                      createdBy: "agent",
                      creationSource: "provider",
                    },
                  },
                  {
                    id: EventId.make("run1-turn-done"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run1.id,
                    occurredAt: tRun1Reply,
                    payload: { ...turn1, status: "completed", completedAt: tRun1Reply },
                  },
                  {
                    id: EventId.make("run1-done"),
                    type: "run.updated",
                    threadId,
                    runId: run1.id,
                    occurredAt: tRun1Reply,
                    payload: {
                      ...run1,
                      status: "completed",
                      startedAt: tRun1Start,
                      completedAt: tRun1Reply,
                    },
                  },
                ],
              });

              const repairEvent = yield* Fiber.join(repairNoticeFiber);
              assert.isTrue(Option.isSome(repairEvent));
              if (
                Option.isSome(repairEvent) &&
                repairEvent.value.event.type === "message.updated"
              ) {
                assert.equal(repairEvent.value.event.payload.createdBy, "system");
                assert.equal(repairEvent.value.event.payload.creationSource, "server");
                expect(repairEvent.value.event.payload.text).toContain("(From t4, not the user)");
                expect(repairEvent.value.event.payload.text).toContain(
                  "Fix and rerun ui-proof preflight for UNVERIFIED_MOCKUP.",
                );
              }

              // Plan card was NOT published; existing open card is STILL pending!
              const afterRefusal = yield* orchestrator.getThreadProjection(threadId);
              assert.deepEqual(
                afterRefusal.runtimeRequests.map((r) => [r.id, r.status]),
                [[existingRequestId, "pending"]],
              );

              // Run 2 was started by the repair notice (`a1`). Now fix the brief and retry -> passes!
              const run2 = afterRefusal.runs.find((r) => r.ordinal === 2)!;
              assert.isDefined(run2);
              const tRun2Start = DateTime.makeUnsafe(DateTime.toEpochMillis(tRun1Reply) + 1_000);
              const turn2 = {
                id: ProviderTurnId.make("turn-run2"),
                providerThreadId: providerThread.id,
                nodeId: run2.rootNodeId!,
                runAttemptId: run2.activeAttemptId,
                nativeTurnRef: null,
                ordinal: 2,
                status: "running" as const,
                startedAt: tRun2Start,
                completedAt: null,
              };
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run2-running"),
                    type: "run.updated",
                    threadId,
                    runId: run2.id,
                    occurredAt: tRun2Start,
                    payload: { ...run2, status: "running", startedAt: tRun2Start },
                  },
                  {
                    id: EventId.make("run2-turn"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run2.id,
                    occurredAt: tRun2Start,
                    payload: turn2,
                  },
                ],
              });

              // Ask Plan card #2 (text-only / verified brief).
              yield* orchestrator.dispatch({
                type: "runtime-request.ask",
                commandId: CommandId.make("plan-mcp-ask2"),
                threadId,
                mcpCredentialId,
                questions: [
                  planQuestion({
                    id: "q-plan-2",
                    question: "Approve verified Plan?",
                    options: [{ label: "Approve", description: "Looks verified." }],
                  }),
                ],
              });

              const seqBeforeRun2End = yield* eventSink.latestSequence();
              const publishedFiber = yield* awaitDomainEvent(
                eventSink,
                seqBeforeRun2End,
                (event) =>
                  event.type === "runtime-request.updated" &&
                  event.threadId === threadId &&
                  event.payload.status === "pending" &&
                  event.payload.id !== existingRequestId,
              ).pipe(Effect.forkScoped);

              const tRun2Reply = DateTime.makeUnsafe(
                DateTime.toEpochMillis(yield* DateTime.now) + 200,
              );
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run2-final-reply"),
                    type: "message.updated",
                    threadId,
                    runId: run2.id,
                    occurredAt: tRun2Reply,
                    payload: {
                      id: MessageId.make("msg-run2-brief"),
                      threadId,
                      runId: run2.id,
                      nodeId: run2.rootNodeId!,
                      role: "assistant",
                      text: "Verified Plan brief for Run 2.",
                      attachments: [],
                      streaming: false,
                      createdAt: tRun2Reply,
                      updatedAt: tRun2Reply,
                      createdBy: "agent",
                      creationSource: "provider",
                    },
                  },
                  {
                    id: EventId.make("run2-turn-done"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run2.id,
                    occurredAt: tRun2Reply,
                    payload: { ...turn2, status: "completed", completedAt: tRun2Reply },
                  },
                  {
                    id: EventId.make("run2-done"),
                    type: "run.updated",
                    threadId,
                    runId: run2.id,
                    occurredAt: tRun2Reply,
                    payload: {
                      ...run2,
                      status: "completed",
                      startedAt: tRun2Start,
                      completedAt: tRun2Reply,
                    },
                  },
                ],
              });

              const published = yield* Fiber.join(publishedFiber);
              assert.isTrue(Option.isSome(published));
              const afterPass = yield* orchestrator.getThreadProjection(threadId);
              // Existing card was atomically replaced; new Plan card is open!
              assert.equal(
                afterPass.runtimeRequests.find((r) => r.id === existingRequestId)?.status,
                "cancelled",
              );
              const openPlan = afterPass.runtimeRequests.find((r) => r.status === "pending")!;
              assert.isDefined(openPlan);
              assert.deepEqual(openPlan.responseCapability, { type: "message" });
              assert.isBelow(
                DateTime.toEpochMillis(openPlan.createdAt),
                DateTime.toEpochMillis(tRun2Reply),
              );
              // Brief association matches Run 2's brief (never Run 1's rejected brief).
              const openItem = afterPass.turnItems.find(
                (item) => item.type === "user_input_request" && item.requestId === openPlan.id,
              )!;
              const turnOrdinals = afterPass.turnItems
                .filter((item) => item.runId === openItem.runId)
                .map((item) => item.ordinal);
              expect(new Set(turnOrdinals).size).toBe(turnOrdinals.length);
              const assembled = assembleQuestionBrief({
                messages: afterPass.messages,
                dynamicTools: afterPass.turnItems,
                requestItems: afterPass.turnItems,
                runtimeRequests: afterPass.runtimeRequests,
                askedAt: DateTime.toEpochMillis(openPlan.createdAt),
                askedRunId: openItem.runId,
                openRequestId: openPlan.id,
              });
              expect(assembled.brief?.text).toBe("Verified Plan brief for Run 2.");

              // Hook received BOTH calls with exact worktreePath and briefs.
              const calls = NodeFS.readFileSync(callsFile, "utf8")
                .trim()
                .split("\n")
                .map((line) => JSON.parse(line));
              expect(calls).toHaveLength(2);
              expect(calls[0].cwd).toBe(worktreePath);
              expect(calls[0].tool_name).toBe("t4_plan_brief");
              expect(calls[0].tool_input.brief).toContain("UNVERIFIED_MOCKUP");
              expect(calls[1].tool_input.brief).toBe("Verified Plan brief for Run 2.");
            }),
          ).pipe(
            Effect.ensuring(
              Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
            ),
          );
        }).pipe(Effect.provide(makeTestLayer())),
      ),
  );

  it.live(
    "caps repeated refusal repairs to prevent loops and drops interrupted/incomplete attempts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-plan-loop-cap-"));
          const alwaysDeny = makeHookScript(
            dir,
            "claude-ui-gate",
            `#!/bin/sh
printf '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":"Still missing finding bullets."}}'
`,
          );

          yield* withEnv(
            {
              T4_LABEL: "t4-usa-rs",
              T4_CLIENT: undefined,
              T4_PLAN_BRIEF_GUARD: alwaysDeny,
            },
            Effect.gen(function* () {
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const eventSink = yield* EventSink.EventSinkV2;
              const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
              const idAllocator = yield* IdAllocator.IdAllocatorV2;
              const threadId = ThreadId.make("t4-usa-rs-loop-cap");
              const mcpCredentialId = "cred-loop-cap";

              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("loop-create"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                projectId: ProjectId.make("project-usa-rs"),
                title: "Loop cap test",
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: "/t3/worktrees/usa-loop",
              });
              const ownership = vi
                .spyOn(sessions, "ownsMcpCredential")
                .mockImplementation(() => Effect.succeed(true));
              yield* Effect.addFinalizer(() => Effect.sync(() => ownership.mockRestore()));

              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("loop-user-start"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                messageId: MessageId.make("loop-user-msg"),
                text: "Propose plan.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });

              const runAndFailPlan = (
                ordinal: number,
                expectEvent: (e: OrchestrationV2DomainEvent) => boolean,
              ) =>
                Effect.gen(function* () {
                  const proj = yield* orchestrator.getThreadProjection(threadId);
                  const run = proj.runs.find((r) => r.ordinal === ordinal)!;
                  const providerThread = proj.providerThreads[0]!;
                  const tStart = DateTime.makeUnsafe(DateTime.toEpochMillis(yield* DateTime.now));
                  const turn = {
                    id: ProviderTurnId.make(`loop-turn-${ordinal}`),
                    providerThreadId: providerThread.id,
                    nodeId: run.rootNodeId!,
                    runAttemptId: run.activeAttemptId,
                    nativeTurnRef: null,
                    ordinal,
                    status: "running" as const,
                    startedAt: tStart,
                    completedAt: null,
                  };
                  yield* eventSink.write({
                    events: [
                      {
                        id: EventId.make(`loop-run-${ordinal}-start`),
                        type: "run.updated",
                        threadId,
                        runId: run.id,
                        occurredAt: tStart,
                        payload: { ...run, status: "running", startedAt: tStart },
                      },
                      {
                        id: EventId.make(`loop-turn-${ordinal}-start`),
                        type: "provider-turn.updated",
                        threadId,
                        runId: run.id,
                        occurredAt: tStart,
                        payload: turn,
                      },
                    ],
                  });
                  yield* orchestrator.dispatch({
                    type: "runtime-request.ask",
                    commandId: CommandId.make(`loop-ask-${ordinal}`),
                    threadId,
                    mcpCredentialId,
                    questions: [planQuestion()],
                  });
                  const seq = yield* eventSink.latestSequence();
                  const waiter = yield* awaitDomainEvent(eventSink, seq, expectEvent).pipe(
                    Effect.forkScoped,
                  );
                  const tEnd = DateTime.makeUnsafe(
                    DateTime.toEpochMillis(yield* DateTime.now) + 100,
                  );
                  yield* eventSink.write({
                    events: [
                      {
                        id: EventId.make(`loop-msg-${ordinal}`),
                        type: "message.updated",
                        threadId,
                        runId: run.id,
                        occurredAt: tEnd,
                        payload: {
                          id: MessageId.make(`loop-brief-${ordinal}`),
                          threadId,
                          runId: run.id,
                          nodeId: run.rootNodeId!,
                          role: "assistant",
                          text: `Attempt ${ordinal} brief ![img](/tmp/m.png)`,
                          attachments: [],
                          streaming: false,
                          createdAt: tEnd,
                          updatedAt: tEnd,
                          createdBy: "agent",
                          creationSource: "provider",
                        },
                      },
                      {
                        id: EventId.make(`loop-turn-${ordinal}-end`),
                        type: "provider-turn.updated",
                        threadId,
                        runId: run.id,
                        occurredAt: tEnd,
                        payload: { ...turn, status: "completed", completedAt: tEnd },
                      },
                      {
                        id: EventId.make(`loop-run-${ordinal}-end`),
                        type: "run.updated",
                        threadId,
                        runId: run.id,
                        occurredAt: tEnd,
                        payload: {
                          ...run,
                          status: "completed",
                          startedAt: tStart,
                          completedAt: tEnd,
                        },
                      },
                    ],
                  });
                  const matched = yield* Fiber.join(waiter);
                  assert.isTrue(Option.isSome(matched));
                  return run;
                });

              // Attempt 1 -> sends repair notice a1 (starts Run 2).
              yield* runAndFailPlan(
                1,
                (e) =>
                  e.type === "message.updated" &&
                  e.payload.id.startsWith("message:t4-plan-brief-refusal:a1:"),
              );
              // Attempt 2 -> sends repair notice a2 (starts Run 3).
              yield* runAndFailPlan(
                2,
                (e) =>
                  e.type === "message.updated" &&
                  e.payload.id.startsWith("message:t4-plan-brief-refusal:a2:"),
              );
              // Attempt 3 -> cap reached: emits system_notice warning, does NOT start Run 4!
              const run3 = yield* runAndFailPlan(
                3,
                (e) =>
                  e.type === "turn-item.updated" &&
                  e.payload.type === "system_notice" &&
                  e.payload.id ===
                    idAllocator.derive.runSignalTurnItem({
                      runId: e.payload.runId!,
                      signal: "t4-plan-brief-stopped",
                    }),
              );
              const afterCap = yield* orchestrator.getThreadProjection(threadId);
              assert.equal(afterCap.runs.length, 3);
              assert.equal(afterCap.runtimeRequests.length, 0);
              const hold = yield* T4PlanBriefGate.T4PlanBriefHold;
              assert.deepEqual(yield* hold.marks, [], "a stopped repair is not asked for again");
              assert.isTrue(
                afterCap.turnItems.some(
                  (item) =>
                    item.type === "system_notice" &&
                    item.runId === run3.id &&
                    item.message.includes("Automatic repair retries stopped"),
                ),
              );

              // Interrupted run discards held Plan without publishing or sending a repair notice.
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("interrupted-user-msg"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                messageId: MessageId.make("msg-user-interrupt-case"),
                text: "Try again.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });
              const proj4 = yield* orchestrator.getThreadProjection(threadId);
              const run4 = proj4.runs.find((r) => r.ordinal === 4)!;
              const t4 = DateTime.makeUnsafe(DateTime.toEpochMillis(yield* DateTime.now));
              const turn4 = {
                id: ProviderTurnId.make("loop-turn-4"),
                providerThreadId: proj4.providerThreads[0]!.id,
                nodeId: run4.rootNodeId!,
                runAttemptId: run4.activeAttemptId,
                nativeTurnRef: null,
                ordinal: 4,
                status: "running" as const,
                startedAt: t4,
                completedAt: null,
              };
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run4-start"),
                    type: "run.updated",
                    threadId,
                    runId: run4.id,
                    occurredAt: t4,
                    payload: { ...run4, status: "running", startedAt: t4 },
                  },
                  {
                    id: EventId.make("turn4-start"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run4.id,
                    occurredAt: t4,
                    payload: turn4,
                  },
                ],
              });
              yield* orchestrator.dispatch({
                type: "runtime-request.ask",
                commandId: CommandId.make("ask-withdrawn"),
                threadId,
                mcpCredentialId,
                questions: [planQuestion()],
              });
              const withdrawn = (yield* hold.marks)[0]!.requestId;
              assert.isTrue(yield* hold.isHeld(withdrawn));
              yield* orchestrator.dispatch({
                type: "runtime-request.withdraw",
                commandId: CommandId.make("withdraw-held"),
                threadId,
              });
              assert.isFalse(yield* hold.isHeld(withdrawn));
              assert.deepEqual(yield* hold.marks, [], "a withdrawn card is not asked for again");
              yield* orchestrator.dispatch({
                type: "runtime-request.ask",
                commandId: CommandId.make("ask-interrupted"),
                threadId,
                mcpCredentialId,
                questions: [planQuestion()],
              });
              // End Run 4 interrupted -> must discard held Plan cleanly.
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run4-interrupted"),
                    type: "run.updated",
                    threadId,
                    runId: run4.id,
                    occurredAt: t4,
                    payload: { ...run4, status: "interrupted", startedAt: t4, completedAt: t4 },
                  },
                ],
              });
              // Verify provider stop signal also drops an incomplete held Plan even on status=completed.
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("stop-signal-user-msg"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                messageId: MessageId.make("msg-user-stop-signal"),
                text: "Try once more.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });
              const proj5 = yield* orchestrator.getThreadProjection(threadId);
              const run5 = proj5.runs.find((r) => r.ordinal === 5)!;
              const t5 = DateTime.makeUnsafe(DateTime.toEpochMillis(yield* DateTime.now));
              const turn5 = {
                id: ProviderTurnId.make("loop-turn-5"),
                providerThreadId: proj5.providerThreads[0]!.id,
                nodeId: run5.rootNodeId!,
                runAttemptId: run5.activeAttemptId,
                nativeTurnRef: null,
                ordinal: 5,
                status: "running" as const,
                startedAt: t5,
                completedAt: null,
              };
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run5-start"),
                    type: "run.updated",
                    threadId,
                    runId: run5.id,
                    occurredAt: t5,
                    payload: { ...run5, status: "running", startedAt: t5 },
                  },
                  {
                    id: EventId.make("turn5-start"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: run5.id,
                    occurredAt: t5,
                    payload: turn5,
                  },
                ],
              });
              yield* orchestrator.dispatch({
                type: "runtime-request.ask",
                commandId: CommandId.make("ask-stop-signal"),
                threadId,
                mcpCredentialId,
                questions: [planQuestion()],
              });
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("run5-stop-signal"),
                    type: "turn-item.updated",
                    threadId,
                    runId: run5.id,
                    nodeId: run5.rootNodeId!,
                    occurredAt: t5,
                    payload: {
                      id: idAllocator.derive.runSignalTurnItem({
                        runId: run5.id,
                        signal: PROVIDER_STOP_REASON_SIGNAL,
                      }),
                      threadId,
                      runId: run5.id,
                      nodeId: run5.rootNodeId!,
                      providerThreadId: proj5.providerThreads[0]!.id,
                      providerTurnId: turn5.id,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal: 999,
                      status: "completed",
                      title: "Stopped by the provider",
                      startedAt: t5,
                      completedAt: t5,
                      updatedAt: t5,
                      type: "system_notice",
                      level: "warning",
                      message: "Hook stopped the turn.",
                    },
                  },
                  {
                    id: EventId.make("run5-done"),
                    type: "run.updated",
                    threadId,
                    runId: run5.id,
                    occurredAt: t5,
                    payload: { ...run5, status: "completed", startedAt: t5, completedAt: t5 },
                  },
                ],
              });
              assert.isUndefined(yield* hold.take(threadId, run4.id));
              assert.deepEqual(
                (yield* hold.marks).map((mark) => mark.runId),
                [run5.id],
                "only the newest lost card stays marked",
              );
              const finalProj = yield* orchestrator.getThreadProjection(threadId);
              assert.equal(finalProj.runtimeRequests.length, 0);
              assert.equal(finalProj.runs.length, 5);
            }),
          ).pipe(
            Effect.ensuring(
              Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
            ),
          );
        }).pipe(Effect.provide(makeTestLayer())),
      ),
  );

  it.live(
    "native Claude questionsAsMessages path holds USA-RS Plan, verifies on completion, and lets newer non-Plan cards supersede it",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-plan-claude-flow-"));
          const seenPath = NodePath.join(dir, "claude-seen.json");
          const allowHook = makeHookScript(
            dir,
            "claude-ui-gate",
            `#!/usr/bin/env node
const fs = require("node:fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.writeFileSync(${JSON.stringify(seenPath)}, JSON.stringify(input));
`,
          );

          yield* withEnv(
            {
              T4_LABEL: "t4-usa-rs",
              T4_CLIENT: undefined,
              T4_CLAUDE_QUESTIONS_AS_MESSAGES: "1",
              T4_PLAN_BRIEF_GUARD: allowHook,
            },
            Effect.gen(function* () {
              const fileSystem = yield* FileSystem.FileSystem;
              const path = yield* Path.Path;
              const random = yield* SecureRandom.SecureRandom;
              const idAllocator = yield* IdAllocator.IdAllocatorV2;
              const orchestrator = yield* Orchestrator.OrchestratorV2;
              const eventSink = yield* EventSink.EventSinkV2;
              const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
              const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
                prefix: "t3-claude-plan-brief-",
              });
              let openedOptions: ClaudeAdapter.ClaudeAgentSdkQueryOptions | undefined;
              const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
                instanceId: claudeInstanceId,
                settings: DEFAULT_CLAUDE_SETTINGS,
                environment: {},
                attachmentsDir,
                fileSystem,
                path,
                random,
                idAllocator,
                queryRunner: {
                  allocateSessionId: Effect.succeed("native-thread-claude-plan-brief"),
                  open: (input) =>
                    Effect.sync(() => {
                      openedOptions = input.options;
                      return {
                        messages: Stream.never,
                        offer: () => Effect.void,
                        setModel: () => Effect.void,
                        applyFlagSettings: () => Effect.void,
                        setPermissionMode: () => Effect.void,
                        backgroundTasks: () => Effect.succeed(false),
                        mcpServerStatus: Effect.succeed([]),
                        readMcpResource: () => Effect.die("unexpected MCP resource read"),
                        callMcpTool: () => Effect.die("unexpected MCP tool call"),
                        mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                        mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                        reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                        listPermissionRules: Effect.die("unexpected permission rules read"),
                        renameSession: () => Effect.void,
                        stopTask: () => Effect.void,
                        interrupt: Effect.void,
                        close: Effect.void,
                      };
                    }),
                  forkSession: () => Effect.die("unused"),
                  subagentLaunchToolUseId: () => Effect.succeed(null),
                  subagentModel: () => Effect.succeed(null),
                  assertComplete: Effect.void,
                },
              });

              const threadId = ThreadId.make("t4-usa-rs-claude-plan");
              const projectId = ProjectId.make("project-usa-rs-claude");
              const worktreePath = "/t3/worktrees/usa-claude-plan";
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("claude-plan-create"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                projectId,
                title: "Claude Plan check",
                modelSelection: { instanceId: claudeInstanceId, model: "claude-sonnet-4-5" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "fix/claude-plan",
                worktreePath,
              });
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("claude-plan-msg"),
                createdBy: "user",
                creationSource: "web",
                threadId,
                messageId: MessageId.make("claude-plan-user"),
                text: "Propose a plan.",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
              });
              const proj = yield* orchestrator.getThreadProjection(threadId);
              const run = proj.runs[0]!;
              const now = yield* DateTime.now;
              const sessionId = ProviderSessionId.make("session-claude-plan");
              const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                runtimeMode: "full-access",
                interactionMode: "default",
                cwd: worktreePath,
              });
              const runtime = yield* adapter.openSession({
                threadId,
                providerSessionId: sessionId,
                runtimePolicy,
                modelSelection: proj.thread.modelSelection,
              });
              const providerThread = yield* runtime.ensureThread({
                threadId,
                modelSelection: proj.thread.modelSelection,
                runtimePolicy,
              });
              yield* runtime.startTurn({
                appThread: proj.thread,
                threadId,
                runId: run.id,
                runOrdinal: 1,
                providerTurnOrdinal: 1,
                attemptId: run.activeAttemptId!,
                rootNodeId: run.rootNodeId!,
                providerThread,
                message: {
                  messageId: MessageId.make("claude-plan-user"),
                  text: "Propose a plan.",
                  attachments: [],
                  createdBy: "user",
                  creationSource: "web",
                },
                modelSelection: proj.thread.modelSelection,
                runtimePolicy,
              });
              const canUseTool = openedOptions?.canUseTool;
              assert.isFunction(canUseTool);

              // Track whether ClaudeAdapterV2 emits any runtime_request.updated for the held Plan.
              const emittedRequests: Array<ProviderAdapter.ProviderAdapterEvent> = [];
              yield* runtime.events.pipe(
                Stream.filter((event) => event.type === "runtime_request.updated"),
                Stream.runForEach((event) => Effect.sync(() => void emittedRequests.push(event))),
                Effect.forkScoped,
              );

              const decision = yield* Effect.promise(() =>
                canUseTool!(
                  "AskUserQuestion",
                  {
                    questions: [
                      {
                        question: "Approve Claude Plan?",
                        header: "Plan",
                        multiSelect: false,
                        options: [
                          {
                            label: "Approve (Recommended)",
                            description: "Proceed.",
                            preview: "Text preview for option A",
                          },
                          { label: "Changes needed", description: "Revise." },
                        ],
                      },
                    ],
                  },
                  {
                    signal: new AbortController().signal,
                    toolUseID: "tool-claude-plan-1",
                    requestId: "request-claude-plan-1",
                  },
                ),
              );
              assert.deepEqual(decision, {
                behavior: "deny",
                message: QUESTION_HELD_NOTE,
                toolUseID: "tool-claude-plan-1",
              });
              // Held in T4PlanBriefHold; NOT emitted immediately!
              assert.equal(emittedRequests.length, 0);
              assert.equal(
                (yield* orchestrator.getThreadProjection(threadId)).runtimeRequests.length,
                0,
              );

              // Complete the run with Claude's final reply -> Orchestrator checks hook and publishes!
              const seqBeforeDone = yield* eventSink.latestSequence();
              const publishedFiber = yield* awaitDomainEvent(
                eventSink,
                seqBeforeDone,
                (event) =>
                  event.type === "runtime-request.updated" &&
                  event.threadId === threadId &&
                  event.payload.status === "pending",
              ).pipe(Effect.forkScoped);

              const tReply = DateTime.makeUnsafe(DateTime.toEpochMillis(yield* DateTime.now) + 200);
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("claude-plan-reply"),
                    type: "message.updated",
                    threadId,
                    runId: run.id,
                    occurredAt: tReply,
                    payload: {
                      id: MessageId.make("claude-plan-final-brief"),
                      threadId,
                      runId: run.id,
                      nodeId: run.rootNodeId!,
                      role: "assistant",
                      text: "Complete Claude text-only Plan brief.",
                      attachments: [],
                      streaming: false,
                      createdAt: tReply,
                      updatedAt: tReply,
                      createdBy: "agent",
                      creationSource: "provider",
                    },
                  },
                  {
                    id: EventId.make("claude-plan-run-done"),
                    type: "run.updated",
                    threadId,
                    runId: run.id,
                    occurredAt: tReply,
                    payload: { ...run, status: "completed", startedAt: now, completedAt: tReply },
                  },
                ],
              });

              const published = yield* Fiber.join(publishedFiber);
              assert.isTrue(Option.isSome(published));
              const seen = JSON.parse(NodeFS.readFileSync(seenPath, "utf8"));
              expect(seen).toEqual({
                hook_event_name: "PreToolUse",
                tool_name: "t4_plan_brief",
                session_id: threadId,
                cwd: worktreePath,
                tool_input: {
                  questions: [
                    {
                      question: "Approve Claude Plan?",
                      header: "Plan",
                      options: [
                        {
                          label: "Approve (Recommended)",
                          description: "Proceed.",
                          preview: "Text preview for option A",
                        },
                        { label: "Changes needed", description: "Revise." },
                      ],
                    },
                  ],
                  brief: "Complete Claude text-only Plan brief.",
                },
              });

              // Also verify ProviderEventIngestor.dismissDuplicateQuestions clears an older held Plan
              // when a newer non-Plan message-mode card is ingested.
              const hold = yield* T4PlanBriefGate.T4PlanBriefHold;
              const heldRun2Id = RunAttemptId.make("attempt-2") as unknown as typeof run.id;
              const tOld = DateTime.makeUnsafe(DateTime.toEpochMillis(tReply) + 1_000);
              const tNew = DateTime.makeUnsafe(DateTime.toEpochMillis(tReply) + 2_000);
              const oldReqId = RuntimeRequestId.make("req-held-superseded");
              const oldNodeId = NodeId.make("node-held-superseded");
              yield* hold.hold({
                threadId,
                runId: heldRun2Id,
                driver: ClaudeAdapter.CLAUDE_PROVIDER,
                providerInstanceId: claudeInstanceId,
                providerSessionId: sessionId,
                cwd: worktreePath,
                node: {
                  id: oldNodeId,
                  threadId,
                  runId: heldRun2Id,
                  parentNodeId: run.rootNodeId!,
                  rootNodeId: run.rootNodeId!,
                  kind: "user_input_request",
                  status: "waiting",
                  countsForRun: false,
                  providerThreadId: providerThread.id,
                  providerTurnId: null,
                  nativeItemRef: null,
                  runtimeRequestId: oldReqId,
                  checkpointScopeId: null,
                  startedAt: tOld,
                  completedAt: null,
                },
                runtimeRequest: {
                  id: oldReqId,
                  nodeId: oldNodeId,
                  providerTurnId: null,
                  nativeRequestRef: null,
                  kind: "user_input",
                  status: "pending",
                  responseCapability: { type: "message" },
                  createdAt: tOld,
                  resolvedAt: null,
                },
                turnItem: {
                  id: TurnItemId.make("item-held-superseded"),
                  threadId,
                  runId: heldRun2Id,
                  nodeId: oldNodeId,
                  providerThreadId: providerThread.id,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 50,
                  status: "waiting",
                  title: null,
                  startedAt: tOld,
                  completedAt: null,
                  updatedAt: tOld,
                  type: "user_input_request",
                  requestId: oldReqId,
                  questions: [planQuestion()],
                  responseMode: "message",
                },
              });
              const newerTurnItem: OrchestrationV2TurnItem = {
                id: TurnItemId.make("item-newer-question"),
                threadId,
                runId: run.id,
                nodeId: run.rootNodeId!,
                providerThreadId: providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 51,
                status: "waiting",
                title: null,
                startedAt: tNew,
                completedAt: null,
                updatedAt: tNew,
                type: "user_input_request",
                requestId: RuntimeRequestId.make("req-newer-question"),
                questions: [
                  {
                    id: "q-normal",
                    header: "Question",
                    question: "Normal question?",
                    options: [{ label: "Yes", description: "Yes" }],
                  },
                ],
                responseMode: "message",
              };
              yield* ingestor.normalize({
                providerSessionId: sessionId,
                providerInstanceId: claudeInstanceId,
                threadId,
                runId: run.id,
                nodeId: run.rootNodeId!,
                event: {
                  type: "turn_item.updated",
                  driver: ClaudeAdapter.CLAUDE_PROVIDER,
                  turnItem: newerTurnItem,
                },
              });
              assert.isUndefined(yield* hold.take(threadId, heldRun2Id));
            }),
          ).pipe(
            Effect.ensuring(
              Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
            ),
          );
        }).pipe(Effect.provide(makeTestLayer())),
      ),
  );

  it.live("leaves non-Plan cards on USA-RS and Plan cards on other clients unheld", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const ownership = vi
          .spyOn(sessions, "ownsMcpCredential")
          .mockImplementation(() => Effect.succeed(true));
        yield* Effect.addFinalizer(() => Effect.sync(() => ownership.mockRestore()));

        const startRunningThread = (id: string) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(id);
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`create-${id}`),
              createdBy: "user",
              creationSource: "web",
              threadId,
              projectId: ProjectId.make(`project-${id}`),
              title: id,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: "/t3/worktrees/demo",
            });
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`msg-${id}`),
              createdBy: "user",
              creationSource: "web",
              threadId,
              messageId: MessageId.make(`user-${id}`),
              text: "Hello",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
            });
            const proj = yield* orchestrator.getThreadProjection(threadId);
            const run = proj.runs[0]!;
            const now = yield* DateTime.now;
            yield* eventSink.write({
              events: [
                {
                  id: EventId.make(`run-${id}`),
                  type: "run.updated",
                  threadId,
                  runId: run.id,
                  occurredAt: now,
                  payload: { ...run, status: "running", startedAt: now },
                },
                {
                  id: EventId.make(`turn-${id}`),
                  type: "provider-turn.updated",
                  threadId,
                  runId: run.id,
                  occurredAt: now,
                  payload: {
                    id: ProviderTurnId.make(`turn-${id}`),
                    providerThreadId: proj.providerThreads[0]!.id,
                    nodeId: run.rootNodeId!,
                    runAttemptId: run.activeAttemptId,
                    nativeTurnRef: null,
                    ordinal: 1,
                    status: "running",
                    startedAt: now,
                    completedAt: null,
                  },
                },
              ],
            });
            return threadId;
          });

        // Non-Plan card on USA-RS posts immediately during the active run.
        const usaThread = yield* startRunningThread("usa-non-plan");
        yield* withEnv(
          { T4_LABEL: "t4-usa-rs", T4_CLIENT: undefined },
          orchestrator.dispatch({
            type: "runtime-request.ask",
            commandId: CommandId.make("ask-usa-question"),
            threadId: usaThread,
            mcpCredentialId: "cred",
            questions: [
              {
                id: "q1",
                header: "Question",
                question: "Continue?",
                options: [{ label: "Yes", description: "Yes" }],
              },
            ],
          }),
        );
        assert.equal(
          (yield* orchestrator.getThreadProjection(usaThread)).runtimeRequests.filter(
            (r) => r.status === "pending",
          ).length,
          1,
        );

        // Plan card on non-USA-RS client posts immediately during the active run.
        const otherThread = yield* startRunningThread("ai-escape-plan");
        yield* withEnv(
          { T4_LABEL: "t4-ai-escape", T4_CLIENT: undefined },
          orchestrator.dispatch({
            type: "runtime-request.ask",
            commandId: CommandId.make("ask-other-plan"),
            threadId: otherThread,
            mcpCredentialId: "cred",
            questions: [planQuestion()],
          }),
        );
        assert.equal(
          (yield* orchestrator.getThreadProjection(otherThread)).runtimeRequests.filter(
            (r) => r.status === "pending",
          ).length,
          1,
        );
      }).pipe(Effect.provide(makeTestLayer())),
    ),
  );

  it.live("posts, returns or drops a Plan card asked in a wake behind another turn (AI-850)", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-plan-wake-"));
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const gate = makeHookScript(
          dir,
          "claude-ui-gate",
          `#!/usr/bin/env node
const fs = require("node:fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.writeFileSync(${JSON.stringify(dir)} + "/" + input.session_id, input.tool_input.brief);
`,
        );
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const hold = yield* T4PlanBriefGate.T4PlanBriefHold;
        const claude = ClaudeAdapter.CLAUDE_PROVIDER;
        const wakeBrief = "The plan: new labels on 12 shelves.";
        const otherText = "That review is already handled.";

        type Queued = "wake" | "agent" | "user" | "script";
        const scenario = (input: {
          readonly name: string;
          /** What is queued behind the turn the card is filed under. */
          readonly queued: ReadonlyArray<Queued>;
          readonly filedTurn: {
            readonly status?: OrchestrationV2Run["status"];
            readonly holdsCall?: boolean;
            readonly stopped?: boolean;
          };
          readonly wakeTurn?: {
            readonly status: OrchestrationV2Run["status"];
            readonly holdsCall?: boolean;
            readonly stopped?: boolean;
            readonly neverStarted?: boolean;
          };
          readonly expected: "posted" | "told" | "dropped";
        }) =>
          Effect.gen(function* () {
            const key = input.name.replaceAll(/[^a-z]+/gi, "-");
            const threadId = ThreadId.make(`t4-plan-wake-${key}`);
            const callId = `toolu_${key}`;
            const write = (events: ReadonlyArray<Record<string, unknown>>) =>
              Effect.gen(function* () {
                const occurredAt = yield* DateTime.now;
                yield* eventSink.write({
                  events: events.map((event, index) => ({
                    id: EventId.make(`${key}-${DateTime.toEpochMillis(occurredAt)}-${index}`),
                    threadId,
                    occurredAt,
                    ...event,
                  })) as unknown as ReadonlyArray<OrchestrationV2DomainEvent>,
                });
              });
            const send = (from: Queued | "start", index: number) =>
              orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`${key}-send-${index}`),
                threadId,
                messageId: MessageId.make(
                  `${from === "script" ? "t4:script:" : ""}${key}-message-${index}`,
                ),
                text: `Message from ${from}`,
                attachments: [],
                createdBy: from === "wake" || from === "agent" ? "agent" : "user",
                creationSource: from === "wake" ? "provider" : from === "agent" ? "server" : "web",
                ...(from === "wake"
                  ? {
                      notification: {
                        source: { kind: "background_task" as const },
                        outcome: "completed" as const,
                        summary: "Recording finished",
                      },
                    }
                  : {}),
                dispatchMode: {
                  type: from === "start" ? "start_immediately" : "queue_after_active",
                },
              });
            const runAt = (ordinal: number) =>
              orchestrator
                .getThreadProjection(threadId)
                .pipe(Effect.map((p) => p.runs.find((run) => run.ordinal === ordinal)!));
            const turnItem = (run: OrchestrationV2Run, ordinal: number, extra: object) => ({
              type: "turn-item.updated",
              runId: run.id,
              nodeId: run.rootNodeId,
              payload: {
                threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal,
                status: "completed",
                title: null,
                startedAt: run.requestedAt,
                completedAt: run.requestedAt,
                updatedAt: run.requestedAt,
                ...extra,
              },
            });
            const reply = (run: OrchestrationV2Run, ordinal: number, text: string) => {
              const messageId = MessageId.make(`${key}-reply-${ordinal}`);
              const at = run.requestedAt;
              return [
                {
                  type: "message.updated",
                  runId: run.id,
                  payload: {
                    id: messageId,
                    threadId,
                    runId: run.id,
                    nodeId: run.rootNodeId,
                    role: "assistant",
                    text,
                    attachments: [],
                    streaming: false,
                    createdBy: "agent",
                    creationSource: "provider",
                    createdAt: at,
                    updatedAt: at,
                  },
                },
                turnItem(run, ordinal, {
                  id: TurnItemId.make(`${key}-reply-item-${ordinal}`),
                  type: "assistant_message",
                  messageId,
                  text,
                  streaming: false,
                }),
              ];
            };
            const callIn = (run: OrchestrationV2Run, ordinal: number, posted: boolean) =>
              turnItem(run, ordinal, {
                id: idAllocator.derive.turnItemFromProviderItem({
                  driver: claude,
                  nativeItemId: callId,
                }),
                nodeId: idAllocator.derive.nodeFromProviderItem({
                  driver: claude,
                  nativeItemId: callId,
                }),
                nativeItemRef: { driver: claude, nativeId: callId, strength: "strong" },
                type: "dynamic_tool",
                status: "failed",
                toolName: "AskUserQuestion",
                input: {},
                ...(posted ? { output: `Error: ${QUESTION_HELD_NOTE}` } : {}),
              });
            const end = (
              run: OrchestrationV2Run,
              turn: {
                readonly status?: OrchestrationV2Run["status"];
                readonly stopped?: boolean;
                readonly neverStarted?: boolean;
              },
            ) =>
              Effect.gen(function* () {
                const now = yield* DateTime.now;
                yield* write([
                  ...(turn.stopped === true
                    ? [
                        turnItem(run, run.ordinal * 100 + 90, {
                          id: idAllocator.derive.runSignalTurnItem({
                            runId: run.id,
                            signal: "interrupt-request",
                          }),
                          type: "run_interrupt_request",
                          message: "Stopped by the user.",
                        }),
                      ]
                    : []),
                  {
                    type: "run.updated",
                    runId: run.id,
                    payload: {
                      ...run,
                      status: turn.status ?? "completed",
                      queuePosition: null,
                      startedAt: turn.neverStarted === true ? null : now,
                      completedAt: now,
                    },
                  },
                ]);
              });
            // A thread's reactions run one after another and start the next queued turn last.
            const endAndStartNext = (run: OrchestrationV2Run, turn: Parameters<typeof end>[1]) =>
              Effect.gen(function* () {
                const after = yield* eventSink.latestSequence();
                const next = yield* awaitDomainEvent(
                  eventSink,
                  after,
                  (event) =>
                    event.type === "run.updated" &&
                    event.threadId === threadId &&
                    event.payload.ordinal > run.ordinal &&
                    event.payload.status !== "queued" &&
                    event.payload.status !== "cancelled",
                ).pipe(Effect.forkScoped({ startImmediately: true }));
                yield* end(run, turn);
                yield* Fiber.join(next);
              });

            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`${key}-create`),
              createdBy: "user",
              creationSource: "web",
              threadId,
              projectId: ProjectId.make("project-usa-rs"),
              title: input.name,
              modelSelection: { instanceId: claudeInstanceId, model: "claude-sonnet-4-5" },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: "/t3/worktrees/usa-wake",
            });
            yield* send("start", 0);
            const filed = yield* runAt(1);
            const askedAt = filed.requestedAt;
            const requestId = RuntimeRequestId.make(`req-${key}`);
            const nodeId = NodeId.make(`node-${key}`);
            const nativeRef = { driver: claude, nativeId: callId, strength: "strong" as const };
            yield* hold.hold({
              threadId,
              runId: filed.id,
              driver: claude,
              providerInstanceId: claudeInstanceId,
              providerSessionId: null,
              cwd: null,
              node: {
                id: nodeId,
                threadId,
                runId: filed.id,
                parentNodeId: filed.rootNodeId,
                rootNodeId: filed.rootNodeId!,
                kind: "user_input_request",
                status: "waiting",
                countsForRun: false,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: nativeRef,
                runtimeRequestId: requestId,
                checkpointScopeId: null,
                startedAt: askedAt,
                completedAt: null,
              },
              runtimeRequest: {
                id: requestId,
                nodeId,
                providerTurnId: null,
                nativeRequestRef: nativeRef,
                kind: "user_input",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: askedAt,
                resolvedAt: null,
              },
              turnItem: {
                id: TurnItemId.make(`item-${key}`),
                threadId,
                runId: filed.id,
                nodeId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: nativeRef,
                parentItemId: null,
                ordinal: 101,
                status: "waiting",
                title: null,
                startedAt: askedAt,
                completedAt: null,
                updatedAt: askedAt,
                type: "user_input_request",
                requestId,
                questions: [planQuestion()],
                responseMode: "message",
              },
            });
            for (const [index, from] of input.queued.entries()) yield* send(from, index + 1);

            const holdsCall = input.filedTurn.holdsCall === true;
            yield* write([
              callIn(filed, 102, holdsCall),
              ...reply(filed, 103, holdsCall ? wakeBrief : otherText),
            ]);
            yield* endAndStartNext(filed, input.filedTurn);

            if (input.wakeTurn !== undefined) {
              const wake = yield* runAt(2);
              assert.equal((yield* hold.peek(threadId, wake.id))?.waitsForWake, true, input.name);
              if (input.wakeTurn.holdsCall === true) {
                yield* write([
                  ...reply(wake, 201, "Now the card."),
                  callIn(wake, 202, true),
                  ...reply(wake, 203, wakeBrief),
                ]);
              }
              yield* endAndStartNext(wake, input.wakeTurn);
            }
            yield* send("agent", 9);
            const { runs } = yield* orchestrator.getThreadProjection(threadId);
            yield* endAndStartNext(
              runs.find((run) => run.status !== "queued" && run.completedAt === null)!,
              {},
            );

            const after = yield* orchestrator.getThreadProjection(threadId);
            const posted = after.runtimeRequests.filter((request) => request.id === requestId);
            const told = after.messages.filter((message) =>
              message.id.startsWith("message:t4-plan-brief-refusal:"),
            );
            assert.deepEqual(
              [
                posted.map((request) => request.status),
                told.map((message) =>
                  message.text.includes(T4PlanBriefGate.PLAN_BRIEF_TURN_LOST_REASON),
                ),
                yield* hold.peek(threadId, filed.id),
              ],
              [
                input.expected === "posted" ? ["pending"] : [],
                input.expected === "told" ? [true] : [],
                undefined,
              ],
              input.name,
            );
            if (input.expected === "posted") {
              assert.equal(
                NodeFS.readFileSync(NodePath.join(dir, threadId), "utf8"),
                wakeBrief,
                input.name,
              );
            }
          });

        yield* withEnv(
          { T4_LABEL: "t4-usa-rs", T4_CLIENT: undefined, T4_PLAN_BRIEF_GUARD: gate },
          Effect.forEach(
            [
              {
                name: "the wake turn has the brief",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "completed", holdsCall: true },
                expected: "posted",
              },
              {
                name: "the filed turn fails before the wake turn has the brief",
                queued: ["wake", "agent"],
                filedTurn: { status: "failed" },
                wakeTurn: { status: "completed", holdsCall: true },
                expected: "posted",
              },
              {
                name: "the wake turn fails",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "failed" },
                expected: "told",
              },
              {
                name: "the wake turn is cancelled while it runs",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "cancelled" },
                expected: "told",
              },
              {
                name: "the wake turn ends without the call",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "completed" },
                expected: "told",
              },
              {
                name: "the filed turn ends with no wake to come",
                queued: ["agent"],
                filedTurn: {},
                expected: "told",
              },
              {
                name: "the user stops the filed turn",
                queued: ["wake", "agent"],
                filedTurn: { stopped: true },
                expected: "dropped",
              },
              {
                name: "the user stops the wake turn",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "interrupted", stopped: true },
                expected: "dropped",
              },
              {
                name: "the wake is taken off the queue",
                queued: ["wake", "agent"],
                filedTurn: {},
                wakeTurn: { status: "cancelled", neverStarted: true },
                expected: "dropped",
              },
              {
                name: "the user writes before the wake turn ends",
                queued: ["wake", "user"],
                filedTurn: {},
                wakeTurn: { status: "completed", holdsCall: true },
                expected: "dropped",
              },
              {
                name: "a script writes before the wake turn ends",
                queued: ["wake", "script"],
                filedTurn: {},
                wakeTurn: { status: "completed", holdsCall: true },
                expected: "posted",
              },
              {
                name: "an agent result waits behind a finished card",
                queued: ["agent"],
                filedTurn: { holdsCall: true },
                expected: "posted",
              },
              {
                name: "a user message waits behind a finished card",
                queued: ["user"],
                filedTurn: { holdsCall: true },
                expected: "dropped",
              },
            ] satisfies ReadonlyArray<Parameters<typeof scenario>[0]>,
            scenario,
            { discard: true },
          ),
        );
      }).pipe(Effect.provide(makeTestLayer())),
    ),
  );
});
