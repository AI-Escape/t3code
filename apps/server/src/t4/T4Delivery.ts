/**
 * t4 fork: delivering a message like t4's `deliver()`: steered into a running turn, or `interrupt`
 * restarts it. Notes: a live question it closed is unanswered, a Claude approval it cut was this
 * message, a settled thread is unsettled. Open message-mode cards get none (AI-114).
 */
import {
  CommandId,
  MessageId,
  type OrchestrationV2ThreadShell,
  type ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Digest from "effect/crypto/Digest";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import {
  hasBlockingRuntimeRequest,
  isRetired,
  isRunning,
  isSettled,
  shortId,
  stateOf,
} from "./T4Threads.ts";

export class T4DeliveryError extends Schema.TaggedError<T4DeliveryError>()("T4DeliveryError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

export interface T4DeliverInput {
  readonly target: OrchestrationV2ThreadShell;
  readonly text: string;
  /** Retried jobs reuse the orchestrator's command and message IDs across restarts. */
  readonly deliveryKey?: string;
  readonly stillCurrent?: Effect.Effect<boolean>;
  readonly senderThreadId?: ThreadId;
  readonly interrupt?: boolean;
  /**
   * Not urgent: a running turn finishes first (queued), so a command it runs is never cut.
   * 185 steered notes cancelled tool calls in a week, mostly test runs re-run (AI-93).
   */
  readonly patient?: boolean;
  /** Skip the delivery notes (the server's own relays). */
  readonly force?: boolean;
  /** Asks nothing of the recipient: a pending settle stands. */
  readonly notice?: boolean;
  readonly createdBy?: "agent" | "user" | "system";
  readonly creationSource?: "mcp" | "server" | "web";
  /** t4 fork (AI-561): explicit messageId (e.g. `t4:brief-resume:<requestId>:<uuid>`). */
  readonly messageId?: MessageId;
}

export interface T4DeliverResult {
  readonly messageId: MessageId;
  readonly delivery: "started" | "queued" | "steered" | "restarted";
  /** How t4's tools describe it to the sender. */
  readonly how: string;
}

export interface T4DeliveryShape {
  readonly deliver: (input: T4DeliverInput) => Effect.Effect<T4DeliverResult, T4DeliveryError>;
  /**
   * `cmd_msg`: a thread-to-thread message as t4 sends it - sender header, the
   * delivery notes; archived targets refused.
   */
  readonly decorate: (input: {
    readonly sender: OrchestrationV2ThreadShell;
    readonly target: OrchestrationV2ThreadShell;
    readonly text: string;
    /** Sent with mode `queue`: the delivery notes for a cut tool call don't apply. */
    readonly queued?: boolean;
  }) => Effect.Effect<string, T4DeliveryError>;
}

export class T4Delivery extends Context.Service<T4Delivery, T4DeliveryShape>()(
  "t3/t4/T4Delivery",
) {}

export const UNANSWERED_QUESTION_NOTE = (questions: ReadonlyArray<string>) =>
  "You still have an unanswered question to the user: " +
  questions.map((q) => `"${q}"`).join("; ") +
  ". This message is NOT their answer, and it may have closed the question's prompt. " +
  "Handle this message, then ask the question again with your ask-user tool - unless " +
  "this message makes it moot.";

export const CANCELLED_TOOL_NOTE =
  'If a tool call of yours was just cancelled ("the user doesn\'t want to proceed"), this ' +
  "message cancelled it - not the user. The user has not asked you to stop; re-run it if you " +
  "still need it and carry on.";

export const REOPENED_SETTLED_NOTE =
  "Your thread was settled; this message reopened it, so it is no longer settled. Handle " +
  "the message, and if your work is still fully closed afterwards (nothing owed, nothing " +
  "awaiting the user), settle again as the last act of this turn.";

/** The delivery notes that apply to a target, as the message's prefix. */
export const deliveryNotes = (input: {
  readonly settled: boolean;
  /** Live questions a message can close. Message-mode ones stay open and get no note (AI-114). */
  readonly questions: ReadonlyArray<string>;
  /** A steer into a Claude turn held on an approval, which the steer cancels. */
  readonly cutsApproval: boolean;
}): ReadonlyArray<string> => [
  ...(input.settled ? [REOPENED_SETTLED_NOTE] : []),
  ...(input.questions.length > 0 ? [UNANSWERED_QUESTION_NOTE(input.questions)] : []),
  ...(input.cutsApproval ? [CANCELLED_TOOL_NOTE] : []),
];

const make = Effect.gen(function* () {
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const store = yield* T4Store.T4Store;
  const ledger = yield* T4Ledger.T4Ledger;
  const config = yield* T4Config.T4ServerConfig;
  const hashes = yield* Digest.Digest;
  const crypto = yield* SecureRandom.SecureRandom;
  const uuid = crypto.uuidV4().pipe(Effect.orDie);

  const fail = (message: string) => (cause: unknown) => new T4DeliveryError({ message, cause });

  /**
   * Live questions the target waits on the user for - ones an incoming message can close.
   * Message-mode questions stay open whatever arrives, so they need no note (AI-114).
   */
  const noQuestions: ReadonlyArray<string> = [];
  const pendingQuestions = (target: OrchestrationV2ThreadShell) =>
    !hasBlockingRuntimeRequest(target) || target.pendingRuntimeRequest?.kind !== "user_input"
      ? Effect.succeed(noQuestions)
      : threadManagement
          .getProjectThreadRecords(
            { projectId: target.projectId, threadId: target.id },
            ["runtimeRequests", "turnItems"],
            // Only question items: a release manager's whole history is 200+ MB.
            { turnItemTypes: ["user_input_request"] },
          )
          .pipe(
            Effect.map((records) => {
              const live = new Set(
                records.runtimeRequests
                  .filter(
                    (request) =>
                      request.kind === "user_input" &&
                      request.status === "pending" &&
                      request.responseCapability.type !== "message",
                  )
                  .map((request) => request.id as string),
              );
              return records.turnItems.flatMap((item) =>
                item.type === "user_input_request" && live.has(item.requestId)
                  ? item.questions.map((question) => question.question || question.header)
                  : [],
              );
            }),
            Effect.orElseSucceed(() => noQuestions),
          );

  /**
   * The delivery notes, prepended when they apply. Claude holds a steer until the command it runs
   * returns, so a steer cancels only a pending approval: 432 notes in a week, <=18 real (AI-125).
   */
  const withNotes = Effect.fn("t4.T4Delivery.withNotes")(function* (
    target: OrchestrationV2ThreadShell,
    text: string,
    queued: boolean,
  ) {
    const questions = yield* pendingQuestions(target);
    const notes = deliveryNotes({
      settled: isSettled(target),
      questions,
      cutsApproval:
        !queued &&
        target.providerInstanceId.startsWith("claude") &&
        isRunning(target) &&
        target.pendingRuntimeRequest !== null &&
        target.pendingRuntimeRequest.kind !== "user_input",
    });
    return notes.length === 0
      ? text
      : `${notes.map((note) => `(Thread tools: ${note})`).join("\n\n")}\n\n${text}`;
  });

  const decorate: T4DeliveryShape["decorate"] = Effect.fn("t4.T4Delivery.decorate")(function* (
    input: Parameters<T4DeliveryShape["decorate"]>[0],
  ) {
    if (input.target.archivedAt !== null) {
      return yield* new T4DeliveryError({
        message: `"${input.target.title}" is archived - its work is closed; start a new thread instead`,
      });
    }
    const header = `Message from thread "${input.sender.title}" (${shortId(input.sender.id)}):\n\n`;
    return yield* withNotes(input.target, header + input.text, input.queued === true);
  });

  const deliver: T4DeliveryShape["deliver"] = Effect.fn("t4.T4Delivery.deliver")(function* (
    input: Parameters<T4DeliveryShape["deliver"]>[0],
  ) {
    if (input.target.archivedAt !== null) {
      return yield* new T4DeliveryError({
        message: `"${input.target.title}" is archived - its work is closed; start a new thread instead`,
      });
    }
    // The freshest view of the target decides the notes and the mode.
    const current = yield* threadManagement
      .getThreadShell(input.target.id)
      .pipe(Effect.orElseSucceed(() => null));
    if (
      input.deliveryKey !== undefined &&
      (!current ||
        current.deletedAt !== null ||
        isRetired(current) ||
        hasBlockingRuntimeRequest(current) ||
        stateOf(current, yield* Clock.currentTimeMillis) === "snoozed")
    ) {
      return yield* new T4DeliveryError({ message: "Recipient no longer available" });
    }
    const target = current ?? input.target;
    const running = isRunning(target);
    const restart = input.interrupt === true && running;
    const queued = !restart && input.patient === true;
    const text =
      input.force === true ? input.text : yield* withNotes(target, input.text, queued && running);

    const world = yield* ledger.world().pipe(Effect.mapError(fail("t4 ledger unavailable")));
    const rmModel = config.releaseManagerModel;
    const modelSelection =
      rmModel !== null &&
      ledger.isReleaseManager(world, target) &&
      target.modelSelection.instanceId === rmModel.instanceId
        ? rmModel
        : undefined;

    const key =
      input.deliveryKey === undefined
        ? undefined
        : "t4:job:" +
          (yield* hashes
            .digestHex(Digest.sha256, new TextEncoder().encode(target.id + ":" + input.deliveryKey))
            .pipe(Effect.mapError(fail("could not identify delivery"))));
    const messageId =
      input.messageId ?? MessageId.make(key === undefined ? yield* uuid : `message:${key}`);
    if (input.stillCurrent && !(yield* input.stillCurrent)) {
      return yield* new T4DeliveryError({ message: "Release changed before delivery" });
    }
    if (input.notice === true) {
      yield* store.addNotice(messageId).pipe(Effect.mapError(fail("t4 store unavailable")));
    }
    const result = yield* threadManagement
      .sendToThread({
        projectId: target.projectId,
        commandId: CommandId.make(key ?? `t4:deliver:${yield* uuid}`),
        threadId: target.id,
        messageId,
        ...(input.senderThreadId === undefined ? {} : { senderThreadId: input.senderThreadId }),
        text,
        attachments: [],
        ...(modelSelection === undefined ? {} : { modelSelection }),
        mode: restart ? "restart" : queued ? "queue" : "auto",
        createdBy: input.createdBy ?? "agent",
        creationSource: input.creationSource ?? "mcp",
      })
      .pipe(Effect.mapError(fail(`could not deliver to "${target.title}"`)));
    const how =
      result.delivery === "restarted"
        ? "its turn was interrupted and restarted with your message"
        : result.delivery === "steered"
          ? "it was mid-turn; the message went straight into the running turn"
          : result.delivery === "queued"
            ? queued && running
              ? "it is mid-turn; the message waits until that turn ends, so nothing it runs is cut (pass interrupt to cut in)"
              : "it was starting a turn; the message is queued right behind it"
            : "delivered";
    return { messageId, delivery: result.delivery, how };
  });

  return T4Delivery.of({ deliver, decorate });
});

export const layer = Layer.effect(T4Delivery, make);
