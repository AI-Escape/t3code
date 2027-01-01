// oxlint-disable effecttsgo/node-builtin-import -- tests write temporary Codex account homes and rollout files.
// oxlint-disable effecttsgo/process-env-in-effect -- tests set T4_CODEX_ACCOUNTS_FILE around each case.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CodexSettings,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
  type ModelSelection,
  type OrchestrationV2ProviderThread,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as CodexClient from "effect-codex-app-server/client";
import * as CodexError from "effect-codex-app-server/errors";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";

import * as PortScanner from "../../preview/PortScanner.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as CodexSampleUsage from "../../usage/CodexSampleUsage.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import * as CodexAdapter from "./CodexAdapter.ts";
import { CODEX_DEFAULT_INSTANCE_ID, CODEX_DRIVER_KIND } from "./CodexAdapterSupport.ts";
import { accountStateWritten } from "../../t4/accountStateFile.ts";
import {
  codexAccountSessionId,
  isCodexAccountExhausted,
  resetCodexAccountState,
} from "../../t4/codexAccounts.ts";

const makeJwt = (payload: Record<string, unknown>): string => {
  const header = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  return `${header}.${body}.sig`;
};

const writeAuth = (dir: string, accountId: string, userId: string) => {
  NodeFS.mkdirSync(dir, { recursive: true });
  NodeFS.writeFileSync(
    NodePath.join(dir, "auth.json"),
    JSON.stringify({
      auth_mode: "chatgpt",
      tokens: {
        access_token: `access-${userId}`,
        refresh_token: `refresh-${userId}`,
        id_token: makeJwt({
          email: `${userId}@example.com`,
          "https://api.openai.com/auth": {
            chatgpt_account_id: accountId,
            chatgpt_user_id: userId,
            chatgpt_plan_type: "pro",
          },
        }),
        account_id: accountId,
      },
    }),
  );
};

const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});

const MODEL_SELECTION: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
};

const RUNTIME_POLICY: ProviderAdapter.ProviderAdapterRuntimePolicy = {
  cwd: "/tmp",
  runtimeMode: "full-access",
  interactionMode: "default",
};

const testLayer = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  PortScanner.layerTest,
  ServerSettings.layerTest(),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const makeFakeAppServer = Effect.fn("makeFakeAppServer")(function* (handlers: {
  readonly onRequest: (
    method: string,
    params: unknown,
    emit: (frame: unknown) => Effect.Effect<void>,
  ) => Effect.Effect<unknown>;
}) {
  const inbound = yield* Queue.unbounded<Uint8Array>();
  const encoder = new TextEncoder();
  const emit = (frame: unknown) =>
    Queue.offer(inbound, encoder.encode(`${JSON.stringify(frame)}\n`)).pipe(Effect.asVoid);
  const requests: Array<{ readonly method: string; readonly params: unknown }> = [];
  const client = yield* CodexClient.make(
    Stdio.make({
      args: Effect.succeed([]),
      stdin: Stream.fromQueue(inbound),
      stdout: () =>
        Sink.forEach((chunk: string | Uint8Array) =>
          Effect.gen(function* () {
            const text = typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
            for (const line of text.split("\n")) {
              if (!line.trim()) continue;
              const frame = JSON.parse(line) as {
                readonly id?: number;
                readonly method?: string;
                readonly params?: unknown;
              };
              if (!frame.method) continue;
              requests.push({ method: frame.method, params: frame.params });
              if (frame.id === undefined) continue;
              const result = yield* handlers.onRequest(frame.method, frame.params, emit);
              yield* emit({ id: frame.id, result });
            }
          }),
        ),
      stderr: () => Sink.drain,
    }),
    {},
    Effect.succeed(
      new CodexError.CodexAppServerTransportError({
        operation: "read-input-stream",
        cause: new Error("fake server closed"),
      }),
    ),
  );
  return { client, emit, requests };
});

it.effect(
  "selects shadow CODEX_HOME, checks rollout owner on resume, and marks usage limits for failover",
  () =>
    Effect.gen(function* () {
      const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-codex-adapter-"));
      const shared = NodePath.join(root, ".codex");
      const home1 = NodePath.join(root, "homes", "acct-1");
      const home2 = NodePath.join(root, "homes", "acct-2");
      NodeFS.mkdirSync(shared, { recursive: true });
      writeAuth(home1, "acct-aaa", "user-1");
      writeAuth(home2, "acct-bbb", "user-2");
      const listFile = NodePath.join(root, "accounts.json");
      NodeFS.writeFileSync(
        listFile,
        JSON.stringify({
          accounts: [
            { key: "acct-1", home: home1 },
            { key: "acct-2", home: home2 },
          ],
        }),
      );
      const rolloutPath = NodePath.join(root, "rollout-acct1.jsonl");
      NodeFS.writeFileSync(
        rolloutPath,
        `${JSON.stringify({
          type: "session_meta",
          payload: { id: "native-1", creator_account_id: "acct-aaa", creator_user_id: "user-1" },
        })}\n`,
      );

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          process.env.T4_CODEX_SHARED_HOME = shared;
          process.env.T4_CODEX_ACCOUNTS_FILE = listFile;
          resetCodexAccountState();
        }),
        () =>
          Effect.promise(async () => {
            delete process.env.T4_CODEX_SHARED_HOME;
            delete process.env.T4_CODEX_ACCOUNTS_FILE;
            resetCodexAccountState();
            await accountStateWritten(NodePath.join(root, "state.json"));
            NodeFS.rmSync(root, { recursive: true, force: true });
          }),
      );

      const opened: Array<{
        readonly providerSessionId: ProviderSessionId;
        readonly homePath: string;
        readonly codexHome: string | undefined;
        readonly launchArgs: string;
      }> = [];
      const unsubscribed: Array<string> = [];
      let turnCounter = 0;
      const serverConfig = yield* ProviderReplayHarness.makeReplayServerConfig("codex-accts").pipe(
        Effect.orDie,
      );

      const adapter = yield* CodexAdapter.makeCodexAdapter({
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        settings: DEFAULT_CODEX_SETTINGS,
        environment: {},
        clientFactory: {
          open: (openInput) =>
            Effect.gen(function* () {
              opened.push({
                providerSessionId: openInput.providerSessionId,
                homePath: openInput.settings.homePath,
                codexHome: openInput.environment.CODEX_HOME,
                launchArgs: openInput.settings.launchArgs,
              });
              const fake = yield* makeFakeAppServer({
                onRequest: (method, params, emit) =>
                  Effect.gen(function* () {
                    if (method === "initialize") {
                      return {
                        userAgent: "codex-test/0.177.1",
                        codexHome: openInput.settings.homePath || shared,
                        platformFamily: "unix",
                        platformOs: "linux",
                      };
                    }
                    if (method === "config/read") {
                      return { config: { mcp_servers: {} }, origins: {}, layers: null };
                    }
                    if (method === "account/rateLimits/read") {
                      return { rateLimits: null };
                    }
                    if (method === "thread/start") {
                      return { thread: { id: "native-1", updatedAt: 1700000000 } };
                    }
                    if (method === "thread/resume") {
                      return {
                        thread: { id: "native-1", updatedAt: 1700000001, path: rolloutPath },
                      };
                    }
                    if (method === "thread/unsubscribe") {
                      const threadId = (params as { threadId: string }).threadId;
                      unsubscribed.push(threadId);
                      return { status: "notLoaded" };
                    }
                    if (method === "turn/start") {
                      turnCounter += 1;
                      const turnId = `turn-${turnCounter}`;
                      const threadId = (params as { threadId: string }).threadId;
                      yield* Effect.forkDetach(
                        Effect.gen(function* () {
                          yield* emit({
                            method: "turn/started",
                            params: {
                              threadId,
                              turn: { id: turnId, items: [], status: "inProgress", error: null },
                            },
                          });
                          yield* emit({
                            method: "turn/completed",
                            params: {
                              threadId,
                              turn: {
                                id: turnId,
                                items: [],
                                status: "failed",
                                error: {
                                  message: "You've hit your usage limit. Try again in 2 hours.",
                                  codexErrorInfo: "usageLimitExceeded",
                                  additionalDetails: null,
                                },
                              },
                            },
                          });
                        }),
                      );
                      return {
                        turn: { id: turnId, items: [], status: "inProgress", error: null },
                      };
                    }
                    return {};
                  }),
              });
              return fake.client;
            }),
        },
        digest: yield* Digest.Digest,
        fileSystem: yield* FileSystem.FileSystem,
        idAllocator: yield* IdAllocator.IdAllocatorV2,
        serverConfig,
        sampleUsage: yield* CodexSampleUsage.CodexSampleUsage.pipe(
          Effect.provide(CodexSampleUsage.layer),
          Effect.provideService(ServerConfig.ServerConfig, serverConfig),
        ),
      });

      const appThreadId = ThreadId.make("thread:codex-multi");
      const now = yield* DateTime.now;
      const nowMs = DateTime.toEpochMillis(now);

      // 1. Open session on acct-1 -> receives shadow home1, CODEX_HOME, and bundled marketplace override.
      const session1 = yield* adapter.openSession({
        threadId: appThreadId,
        providerSessionId: codexAccountSessionId("acct-1"),
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
      });
      assert.equal(opened[0]?.homePath, home1);
      assert.equal(opened[0]?.codexHome, home1);
      assert.include(opened[0]?.launchArgs ?? "", "marketplaces.openai-bundled.source=");

      // 2. Resume matching rollout on acct-1 succeeds natively.
      const storedThread: OrchestrationV2ProviderThread = {
        id: ProviderThreadId.make("pt:codex-multi"),
        driver: CODEX_DRIVER_KIND,
        providerInstanceId: ProviderInstanceId.make("codex"),
        providerSessionId: codexAccountSessionId("acct-1"),
        appThreadId,
        ownerNodeId: null,
        nativeThreadRef: {
          driver: CODEX_DRIVER_KIND,
          nativeId: "native-1",
          strength: "strong",
        },
        nativeConversationHeadRef: null,
        status: "not_loaded",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      };
      const resumedSame = yield* session1.resumeThread({
        providerThread: storedThread,
        threadId: appThreadId,
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
      });
      assert.equal(resumedSame.nativeThreadRef?.nativeId, "native-1");
      assert.deepEqual(unsubscribed, []);

      // 3. Usage limit on acct-1 marks acct-1 exhausted and sets failover message + ~1 min resetAt.
      const terminalDeferred =
        yield* Deferred.make<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>
        >();
      yield* session1.events.pipe(
        Stream.runForEach((event) =>
          event.type === "turn.terminal"
            ? Deferred.succeed(terminalDeferred, event).pipe(Effect.asVoid)
            : Effect.void,
        ),
        Effect.forkScoped,
      );
      yield* session1.startTurn({
        threadId: appThreadId,
        runId: RunId.make("run:1"),
        runOrdinal: 1,
        attemptId: RunAttemptId.make("attempt:1"),
        rootNodeId: NodeId.make("node:1"),
        providerThread: resumedSame,
        providerTurnOrdinal: 1,
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
        message: {
          messageId: MessageId.make("msg:1"),
          text: "hello",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
        appThread: {
          id: appThreadId,
          projectId: ProjectId.make("project:1"),
          title: "Test",
          branch: null,
          worktreePath: null,
          providerInstanceId: ProviderInstanceId.make("codex"),
          modelSelection: MODEL_SELECTION,
          runtimeMode: "full-access",
          interactionMode: "default",
          createdAt: now,
          updatedAt: now,
        } as never,
      });
      const terminal = yield* Deferred.await(terminalDeferred);
      assert.equal(terminal.status, "failed");
      if (terminal.status === "failed") {
        assert.equal(terminal.failure.class, "usage_limit");
        assert.include(terminal.failure.message, "continues on another Codex account");
        assert.isNotNull(terminal.failure.resetAt);
      }
      assert.isTrue(isCodexAccountExhausted("acct-1", nowMs));
      assert.isFalse(isCodexAccountExhausted("acct-2", nowMs));

      // 4. Open session on acct-2 and resume acct-1's rollout -> unsubscribes and fails with
      //    ProviderAdapterResumeThreadError so ProviderTurnStartService runs visible-history handoff.
      const session2 = yield* adapter.openSession({
        threadId: appThreadId,
        providerSessionId: codexAccountSessionId("acct-2"),
        modelSelection: MODEL_SELECTION,
        runtimePolicy: RUNTIME_POLICY,
      });
      assert.equal(opened[1]?.homePath, home2);
      const mismatched = yield* Effect.result(
        session2.resumeThread({
          providerThread: { ...storedThread, providerSessionId: codexAccountSessionId("acct-2") },
          threadId: appThreadId,
          modelSelection: MODEL_SELECTION,
          runtimePolicy: RUNTIME_POLICY,
        }),
      );
      assert.equal(mismatched._tag, "Failure");
      if (mismatched._tag === "Failure") {
        assert.equal(mismatched.failure._tag, "ProviderAdapterResumeThreadError");
      }
      assert.deepEqual(unsubscribed, ["native-1"]);
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);
