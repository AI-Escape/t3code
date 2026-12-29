import type { ProviderUserInputAnswers, UserInputAttachments } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import {
  parseThreadSegmentFromAttachmentId,
  resolveAttachmentPath,
  toSafeThreadAttachmentSegment,
} from "../attachmentStore.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";
import * as DocumentText from "./DocumentText.ts";

class UserInputAttachmentError extends Schema.TaggedError<UserInputAttachmentError>()(
  "UserInputAttachmentError",
  {
    operation: Schema.String,
    issue: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

const quoteReference = Schema.encodeSync(Schema.fromJsonString(Schema.String));

/** Keep provider answer protocols unchanged; paths refer to files on the provider's server. */
export const appendUserInputAttachmentPaths = Effect.fn("appendUserInputAttachmentPaths")(
  function* (input: {
    answers: ProviderUserInputAnswers;
    attachmentsByQuestionId?: UserInputAttachments | undefined;
    attachmentsDir: string;
    threadId?: string | undefined;
    cwd?: string | undefined;
  }) {
    const answers = new Map(Object.entries(input.answers));
    const fs = yield* FileSystem.FileSystem;
    const documents = yield* DocumentText.DocumentText;

    const resolvedByQuestion = new Map<
      string,
      Array<{
        readonly attachment: UserInputAttachments[string][number];
        readonly path: string;
        readonly extracted: string | undefined;
      }>
    >();
    const localPathsToStage: Array<string> = [];
    let firstAttachmentId: string | undefined;

    for (const [questionId, attachments] of Object.entries(input.attachmentsByQuestionId ?? {})) {
      if (attachments.length === 0) continue;
      const resolvedEntries: Array<{
        readonly attachment: UserInputAttachments[string][number];
        readonly path: string;
        readonly extracted: string | undefined;
      }> = [];
      for (const attachment of attachments) {
        firstAttachmentId ??= attachment.id;
        const path = resolveAttachmentPath({ attachmentsDir: input.attachmentsDir, attachment });
        if (
          !path ||
          !(yield* fs.exists(path).pipe(
            Effect.mapError(
              (cause) =>
                new UserInputAttachmentError({
                  operation: "respondToUserInput",
                  issue: `Could not access attachment '${attachment.name}'.`,
                  cause,
                }),
            ),
          ))
        ) {
          return yield* new UserInputAttachmentError({
            operation: "respondToUserInput",
            issue: `Attachment '${attachment.name}' is no longer available. Attach it again.`,
          });
        }
        const extracted = yield* documents.ensure(path);
        localPathsToStage.push(path);
        if (extracted !== undefined) localPathsToStage.push(extracted);
        resolvedEntries.push({ attachment, path, extracted });
      }
      resolvedByQuestion.set(questionId, resolvedEntries);
    }

    // t4 fork (AI-770): stage user-input attachments onto the owning Session Box and rewrite paths.
    let stagedPaths: ReadonlyMap<string, string> = new Map();
    if (localPathsToStage.length > 0) {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isSome(boxesOpt)) {
        const manager = boxesOpt.value;
        let box =
          (input.threadId ? yield* manager.getBoxForThread(input.threadId) : null) ??
          (input.cwd ? yield* manager.getBoxForPath(input.cwd) : null);
        if (box === null && firstAttachmentId !== undefined) {
          const segment = parseThreadSegmentFromAttachmentId(firstAttachmentId);
          if (segment !== null) {
            box = yield* manager.getBoxForThread(segment);
            if (box === null) {
              const activeBoxes = yield* manager.listBoxes({ includeTerminated: false });
              box =
                activeBoxes.find(
                  (candidate) => toSafeThreadAttachmentSegment(candidate.threadId) === segment,
                ) ?? null;
            }
          }
        }
        if (box !== null && box.state !== "terminated") {
          stagedPaths = yield* manager
            .stageInboundAttachments(box.threadId, localPathsToStage)
            .pipe(Effect.orElseSucceed((): ReadonlyMap<string, string> => new Map()));
        }
      }
    }

    for (const [questionId, entries] of resolvedByQuestion) {
      const references = entries.map(({ attachment, path, extracted }) => {
        const effectivePath = stagedPaths.get(path) ?? path;
        const effectiveExtracted =
          extracted !== undefined ? (stagedPaths.get(extracted) ?? extracted) : undefined;
        return `Attached ${attachment.type} ${quoteReference(attachment.name)}: ${quoteReference(effectivePath)}${effectiveExtracted ? ` (text extracted to: ${quoteReference(effectiveExtracted)})` : ""}`;
      });
      const answer = answers.get(questionId);
      const text = references.join("\n");
      answers.set(
        questionId,
        Array.isArray(answer)
          ? [...answer, text]
          : typeof answer === "string" && answer.length > 0
            ? `${answer}\n\n${text}`
            : text,
      );
    }
    return Object.fromEntries(answers);
  },
);
