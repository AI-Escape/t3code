import type { ChatAttachment, ProviderUserInputAnswers } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";

import { resolveAttachmentPath } from "../attachmentStore.ts";
import type * as ServerConfig from "../config.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";

const EMPTY_ARTIFACT_STAGING_RESULT: T4SessionBoxManager.StageReferencedArtifactsResult = {
  staged: [],
  skipped: [],
  failed: [],
  diverged: [],
};

/**
 * Stages both T3 native `ChatAttachment[]` entries and text-referenced `~/artifacts/...`
 * files onto the thread's EC2 Session Box before turn start or mid-turn steer delivery.
 */
export const stageMessageForSessionBox = Effect.fn(
  "sessionBoxInboundStaging.stageMessageForSessionBox",
)(function* (input: {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly threadId: string;
  readonly worktreePath: string | null | undefined;
  readonly text: string;
  readonly suppressArtifactNotes?: boolean;
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly serverConfigOpt: Option.Option<ServerConfig.ServerConfig["Service"]>;
  readonly fileSystemOpt: Option.Option<FileSystem.FileSystem>;
}) {
  let deliveredText = input.text;

  if (input.attachments.length > 0 && Option.isSome(input.serverConfigOpt)) {
    const attachmentsDir = input.serverConfigOpt.value.attachmentsDir;
    const localPaths: Array<string> = [];
    const extractedByLocal = new Map<string, string>();
    for (const attachment of input.attachments) {
      const localPath = resolveAttachmentPath({ attachmentsDir, attachment });
      if (localPath === null) continue;
      localPaths.push(localPath);
      if (Option.isSome(input.fileSystemOpt)) {
        const extractedPath = yield* DocumentText.resolveExtractedTextPath(localPath).pipe(
          Effect.provideService(FileSystem.FileSystem, input.fileSystemOpt.value),
        );
        if (extractedPath !== undefined) {
          extractedByLocal.set(localPath, extractedPath);
          localPaths.push(extractedPath);
        }
      }
    }
    if (localPaths.length > 0) {
      const stagedPaths = yield* input.manager
        .stageInboundAttachments(input.threadId, localPaths, input.worktreePath)
        .pipe(Effect.orElseSucceed((): ReadonlyMap<string, string> => new Map()));
      if (stagedPaths.size > 0) {
        for (const [localPath, remotePath] of stagedPaths) {
          deliveredText = deliveredText.replaceAll(localPath, remotePath);
        }
        const stagedLines: Array<string> = [];
        for (const attachment of input.attachments) {
          const localPath = resolveAttachmentPath({ attachmentsDir, attachment });
          if (localPath === null) continue;
          const remotePath = stagedPaths.get(localPath);
          if (remotePath === undefined) continue;
          const extractedLocal = extractedByLocal.get(localPath);
          const extractedRemote =
            extractedLocal !== undefined ? stagedPaths.get(extractedLocal) : undefined;
          stagedLines.push(
            extractedRemote !== undefined
              ? `- ${attachment.name}: ${remotePath} (text extracted to: ${extractedRemote})`
              : `- ${attachment.name}: ${remotePath}`,
          );
        }
        if (stagedLines.length > 0) {
          const stagedNote = `[Session Box staged attachments]\n${stagedLines.join("\n")}`;
          deliveredText =
            deliveredText.length > 0 ? `${deliveredText}\n\n${stagedNote}` : stagedNote;
        }
      }
    }
  }

  if (deliveredText.includes("/artifacts/")) {
    const artifactResult = yield* input.manager
      .stageReferencedArtifacts(input.threadId, [deliveredText], input.worktreePath)
      .pipe(Effect.orElseSucceed(() => EMPTY_ARTIFACT_STAGING_RESULT));
    if (input.suppressArtifactNotes !== true) {
      const note = T4SessionBoxManager.formatArtifactStagingNotes(artifactResult);
      if (note !== null) {
        deliveredText = deliveredText.length > 0 ? `${deliveredText}\n\n${note}` : note;
      }
    }
  }

  return deliveredText;
});

function artifactRelativeSuffix(absPath: string): string {
  const marker = "/artifacts/";
  const idx = absPath.indexOf(marker);
  return idx === -1 ? absPath : absPath.slice(idx + 1);
}

function textMentionsArtifactPath(text: string, absPath: string): boolean {
  if (text.includes(absPath)) return true;
  const relSuffix = artifactRelativeSuffix(absPath);
  if (text.includes(relSuffix)) return true;
  if (text.includes("%")) {
    try {
      const decoded = decodeURIComponent(text);
      return decoded.includes(absPath) || decoded.includes(relSuffix);
    } catch {
      return false;
    }
  }
  return false;
}

function filterStagingResultForText(
  result: T4SessionBoxManager.StageReferencedArtifactsResult,
  text: string,
): T4SessionBoxManager.StageReferencedArtifactsResult {
  return {
    staged: [],
    skipped: [],
    failed: result.failed.filter((item) => textMentionsArtifactPath(text, item.path)),
    diverged: result.diverged.filter((path) => textMentionsArtifactPath(text, path)),
  };
}

/**
 * Stages text-referenced `~/artifacts/...` files from live runtime-request responses
 * (user_input answers and approval feedback) onto the thread's Session Box.
 */
export const stageRuntimeRequestResponseForSessionBox = Effect.fn(
  "sessionBoxInboundStaging.stageRuntimeRequestResponseForSessionBox",
)(function* (input: {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly threadId: string;
  readonly worktreePath: string | null | undefined;
  readonly feedback: string | undefined;
  readonly answers: ProviderUserInputAnswers | undefined;
}) {
  const candidateTexts: Array<string> = [];
  if (typeof input.feedback === "string" && input.feedback.includes("/artifacts/")) {
    candidateTexts.push(input.feedback);
  }
  if (input.answers !== undefined) {
    for (const value of Object.values(input.answers)) {
      if (typeof value === "string") {
        if (value.includes("/artifacts/")) candidateTexts.push(value);
      } else if (Array.isArray(value)) {
        for (const item of value) {
          if (typeof item === "string" && item.includes("/artifacts/")) {
            candidateTexts.push(item);
          }
        }
      }
    }
  }
  if (candidateTexts.length === 0) {
    return { feedback: input.feedback, answers: input.answers };
  }

  const result = yield* input.manager
    .stageReferencedArtifacts(input.threadId, candidateTexts, input.worktreePath)
    .pipe(Effect.orElseSucceed(() => EMPTY_ARTIFACT_STAGING_RESULT));
  const fullNote = T4SessionBoxManager.formatArtifactStagingNotes(result);
  if (fullNote === null) {
    return { feedback: input.feedback, answers: input.answers };
  }

  let effectiveFeedback = input.feedback;
  let appendedAnywhere = false;

  if (typeof effectiveFeedback === "string" && effectiveFeedback.includes("/artifacts/")) {
    const fieldNote = T4SessionBoxManager.formatArtifactStagingNotes(
      filterStagingResultForText(result, effectiveFeedback),
    );
    if (fieldNote !== null) {
      effectiveFeedback = `${effectiveFeedback}\n\n${fieldNote}`;
      appendedAnywhere = true;
    }
  }

  let effectiveAnswers = input.answers;
  if (input.answers !== undefined) {
    const updatedMap = new Map<string, unknown>(Object.entries(input.answers));
    let mutatedAnswers = false;
    for (const [questionId, value] of updatedMap) {
      if (typeof value === "string" && value.includes("/artifacts/")) {
        const fieldNote = T4SessionBoxManager.formatArtifactStagingNotes(
          filterStagingResultForText(result, value),
        );
        if (fieldNote !== null) {
          updatedMap.set(questionId, `${value}\n\n${fieldNote}`);
          mutatedAnswers = true;
          appendedAnywhere = true;
        }
      } else if (Array.isArray(value)) {
        const joined = value.filter((item): item is string => typeof item === "string").join("\n");
        if (joined.includes("/artifacts/")) {
          const fieldNote = T4SessionBoxManager.formatArtifactStagingNotes(
            filterStagingResultForText(result, joined),
          );
          if (fieldNote !== null) {
            updatedMap.set(questionId, [...value, fieldNote]);
            mutatedAnswers = true;
            appendedAnywhere = true;
          }
        }
      }
    }
    if (mutatedAnswers) {
      effectiveAnswers = Object.fromEntries(updatedMap);
    }
  }

  // Fallback when a path matched via filesystem walk or encoding without matching per-field substring.
  if (!appendedAnywhere) {
    if (typeof effectiveFeedback === "string" && effectiveFeedback.includes("/artifacts/")) {
      effectiveFeedback = `${effectiveFeedback}\n\n${fullNote}`;
    } else if (effectiveAnswers !== undefined) {
      const updatedMap = new Map<string, unknown>(Object.entries(effectiveAnswers));
      for (const [questionId, value] of updatedMap) {
        if (typeof value === "string" && value.includes("/artifacts/")) {
          updatedMap.set(questionId, `${value}\n\n${fullNote}`);
          effectiveAnswers = Object.fromEntries(updatedMap);
          break;
        }
        if (
          Array.isArray(value) &&
          value.some((item) => typeof item === "string" && item.includes("/artifacts/"))
        ) {
          updatedMap.set(questionId, [...value, fullNote]);
          effectiveAnswers = Object.fromEntries(updatedMap);
          break;
        }
      }
    }
  }

  return { feedback: effectiveFeedback, answers: effectiveAnswers };
});
