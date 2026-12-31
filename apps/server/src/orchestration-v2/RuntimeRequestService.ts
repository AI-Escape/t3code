import {
  ProviderApprovalDecision,
  ProviderSessionId,
  ProviderUserInputAnswers,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import {
  needsSessionBoxInboundStaging,
  stageRuntimeRequestResponseForSessionBox,
} from "./sessionBoxInboundStaging.ts";

export class RuntimeRequestResponseExecutionError extends Schema.TaggedError<RuntimeRequestResponseExecutionError>()(
  "RuntimeRequestResponseExecutionError",
  {
    reason: Schema.Literals([
      "request-missing",
      "request-not-ready",
      "request-not-resumable",
      "provider-session-not-active",
      "unexpected-failure",
    ]),
    threadId: ThreadId,
    providerSessionId: ProviderSessionId,
    requestId: RuntimeRequestId,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "request-missing":
        return `Runtime request ${this.requestId} no longer exists on thread ${this.threadId}.`;
      case "request-not-ready":
        return `Runtime request ${this.requestId} on thread ${this.threadId} is not ready for response execution.`;
      case "request-not-resumable":
        return `Runtime request ${this.requestId} on thread ${this.threadId} is not resumable on provider session ${this.providerSessionId}.`;
      case "provider-session-not-active":
        return `Provider session ${this.providerSessionId} is not active for runtime request ${this.requestId} on thread ${this.threadId}.`;
      case "unexpected-failure":
        return `Failed to respond to runtime request ${this.requestId} on thread ${this.threadId} via provider session ${this.providerSessionId}.`;
    }
  }
}

const isRuntimeRequestResponseExecutionError = Schema.is(RuntimeRequestResponseExecutionError);

export interface RuntimeRequestServiceV2Shape {
  readonly respond: (input: {
    readonly threadId: ThreadId;
    readonly providerSessionId: ProviderSessionId;
    readonly requestId: RuntimeRequestId;
    readonly decision?: ProviderApprovalDecision;
    readonly feedback?: string;
    readonly answers?: ProviderUserInputAnswers;
  }) => Effect.Effect<void, RuntimeRequestResponseExecutionError>;
}

export class RuntimeRequestServiceV2 extends Context.Service<
  RuntimeRequestServiceV2,
  RuntimeRequestServiceV2Shape
>()("t3/orchestration-v2/RuntimeRequestService/RuntimeRequestServiceV2") {}

export const layer: Layer.Layer<
  RuntimeRequestServiceV2,
  never,
  ProjectionStore.ProjectionStoreV2 | ProviderSessionManager.ProviderSessionManagerV2
> = Layer.effect(
  RuntimeRequestServiceV2,
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const capturedSessionBoxes = yield* Effect.serviceOption(
      T4SessionBoxManager.T4SessionBoxManager,
    );
    const capturedServerConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    const capturedFileSystem = yield* Effect.serviceOption(FileSystem.FileSystem);

    return RuntimeRequestServiceV2.of({
      respond: Effect.fn("RuntimeRequestService.respond")(
        function* (input) {
          const request = yield* projections.getRuntimeRequest(input.threadId, input.requestId);
          if (request === undefined) {
            return yield* new RuntimeRequestResponseExecutionError({
              reason: "request-missing",
              threadId: input.threadId,
              providerSessionId: input.providerSessionId,
              requestId: input.requestId,
            });
          }
          // Dispatch persists resolution before this effect runs; pending requests are not executable.
          if (request.status !== "resolved") {
            return yield* new RuntimeRequestResponseExecutionError({
              reason: "request-not-ready",
              threadId: input.threadId,
              providerSessionId: input.providerSessionId,
              requestId: input.requestId,
            });
          }
          if (
            request.responseCapability.type !== "live" ||
            request.responseCapability.providerSessionId !== input.providerSessionId
          ) {
            return yield* new RuntimeRequestResponseExecutionError({
              reason: "request-not-resumable",
              threadId: input.threadId,
              providerSessionId: input.providerSessionId,
              requestId: input.requestId,
            });
          }
          const session = yield* sessions.get(input.providerSessionId);
          if (Option.isNone(session)) {
            return yield* new RuntimeRequestResponseExecutionError({
              reason: "provider-session-not-active",
              threadId: input.threadId,
              providerSessionId: input.providerSessionId,
              requestId: input.requestId,
            });
          }
          let effectiveFeedback = input.feedback;
          let effectiveAnswers = input.answers;
          // t4 fork (AI-796, AI-798): stage referenced ~/artifacts and secret file paths in live card answers and approval feedback.
          const liveBoxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
          const boxesOpt = Option.isSome(liveBoxesOpt) ? liveBoxesOpt : capturedSessionBoxes;
          if (Option.isSome(boxesOpt)) {
            const hasStageableText =
              (typeof input.feedback === "string" &&
                needsSessionBoxInboundStaging(input.feedback)) ||
              (input.answers !== undefined &&
                Object.values(input.answers).some(
                  (value) =>
                    (typeof value === "string" && needsSessionBoxInboundStaging(value)) ||
                    (Array.isArray(value) &&
                      value.some(
                        (item) => typeof item === "string" && needsSessionBoxInboundStaging(item),
                      )),
                ));
            if (hasStageableText) {
              const worktreePath = yield* projections.getThreadRecords(input.threadId, []).pipe(
                Effect.map(({ thread }) => thread.worktreePath),
                Effect.orElseSucceed(() => null),
              );
              const liveServerConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
              const serverConfigOpt = Option.isSome(liveServerConfigOpt)
                ? liveServerConfigOpt
                : capturedServerConfig;
              const liveFileSystemOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
              const fileSystemOpt = Option.isSome(liveFileSystemOpt)
                ? liveFileSystemOpt
                : capturedFileSystem;
              const staged = yield* stageRuntimeRequestResponseForSessionBox({
                manager: boxesOpt.value,
                threadId: input.threadId,
                worktreePath,
                feedback: effectiveFeedback,
                answers: effectiveAnswers,
                serverConfigOpt,
                fileSystemOpt,
              });
              effectiveFeedback = staged.feedback;
              effectiveAnswers = staged.answers;
            }
          }
          yield* session.value.respondToRuntimeRequest({
            requestId: input.requestId,
            ...(input.decision === undefined ? {} : { decision: input.decision }),
            ...(effectiveFeedback === undefined ? {} : { feedback: effectiveFeedback }),
            ...(effectiveAnswers === undefined ? {} : { answers: effectiveAnswers }),
          });
        },
        (effect, input) =>
          effect.pipe(
            Effect.mapError((cause) =>
              isRuntimeRequestResponseExecutionError(cause)
                ? cause
                : new RuntimeRequestResponseExecutionError({
                    reason: "unexpected-failure",
                    threadId: input.threadId,
                    providerSessionId: input.providerSessionId,
                    requestId: input.requestId,
                    cause,
                  }),
            ),
          ),
      ),
    });
  }),
);
