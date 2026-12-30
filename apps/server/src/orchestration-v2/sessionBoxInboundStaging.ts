import type { ChatAttachment, ProviderUserInputAnswers } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";

import { resolveAttachmentPath } from "../attachmentStore.ts";
import type * as ServerConfig from "../config.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";

const DEFAULT_REMOTE_SECRETS_DIR = "/run/t4-secrets";

const EMPTY_ARTIFACT_STAGING_RESULT: T4SessionBoxManager.StageReferencedArtifactsResult = {
  staged: [],
  skipped: [],
  failed: [],
  diverged: [],
};

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function buildSecretPathRegex(prefix: string): RegExp {
  return new RegExp(
    `(?<![A-Za-z0-9_./-])${escapeRegExp(prefix)}([0-9a-f]{32})(?![0-9a-zA-Z_/-]|\\.[0-9a-zA-Z_-])`,
    "g",
  );
}

export function hasSecretFileReferenceText(text: string): boolean {
  return text.includes("/secrets/files/") || text.includes("/request-secrets/");
}

export function needsSessionBoxInboundStaging(
  text: string,
  attachments: ReadonlyArray<ChatAttachment> = [],
): boolean {
  return attachments.length > 0 || text.includes("/artifacts/") || hasSecretFileReferenceText(text);
}

interface ExtractedSecretFileRefs {
  readonly allNames: ReadonlyArray<string>;
  readonly remoteNames: ReadonlySet<string>;
}

function extractSecretFileNames(
  texts: ReadonlyArray<string>,
  hostPrefix: string | null,
  remotePrefix: string,
): ExtractedSecretFileRefs {
  const ordered: Array<string> = [];
  const seen = new Set<string>();
  const remoteNames = new Set<string>();
  const hostRe = hostPrefix !== null ? buildSecretPathRegex(hostPrefix) : null;
  const remoteRe = buildSecretPathRegex(remotePrefix);

  for (const text of texts) {
    if (hostRe !== null && hostPrefix !== null && text.includes(hostPrefix)) {
      hostRe.lastIndex = 0;
      let match: RegExpExecArray | null;
      while ((match = hostRe.exec(text)) !== null) {
        const name = match[1]!;
        if (!seen.has(name)) {
          seen.add(name);
          ordered.push(name);
        }
      }
    }
    if (text.includes(remotePrefix)) {
      remoteRe.lastIndex = 0;
      let match: RegExpExecArray | null;
      while ((match = remoteRe.exec(text)) !== null) {
        const name = match[1]!;
        remoteNames.add(name);
        if (!seen.has(name)) {
          seen.add(name);
          ordered.push(name);
        }
      }
    }
  }

  return { allNames: ordered, remoteNames };
}

function rewriteSecretPathsForPrefix(
  text: string,
  fromPrefix: string,
  targetByFileName: ReadonlyMap<string, string>,
): string {
  if (targetByFileName.size === 0 || !text.includes(fromPrefix)) return text;
  const pattern = buildSecretPathRegex(fromPrefix);
  return text.replace(pattern, (fullMatch, fileName: string) => {
    const replacement = targetByFileName.get(fileName);
    return replacement ?? fullMatch;
  });
}

function formatSecretStagingNotes(input: {
  readonly missing: ReadonlyArray<string>;
  readonly failed: ReadonlyArray<T4SessionBoxManager.StageSecretFileFailure>;
}): string | null {
  const lines: Array<string> = [];
  for (const fileName of input.missing) {
    lines.push(
      `- Secret file ${fileName} is no longer available on the host (expired or deleted) and could not be staged onto this Session Box.`,
    );
  }
  for (const failure of input.failed) {
    lines.push(
      `- Failed to stage secret file ${failure.fileName} onto this Session Box: ${failure.reason}.`,
    );
  }
  if (lines.length === 0) return null;
  return `[Session Box secret staging notice]\n${lines.join("\n")}`;
}

/**
 * Stages referenced `request_secret` / pasted secret files onto the thread's Session Box
 * (rewriting host `<secretsDir>/files/<32-hex>` -> `/run/t4-secrets/request-secrets/<32-hex>`),
 * or rewrites `/run/t4-secrets/request-secrets/<32-hex>` back to `<secretsDir>/files/<32-hex>`
 * when delivering to a local `mserv` thread and the regular non-symlink host file exists.
 */
export const stageSecretFilesForTexts = Effect.fn(
  "sessionBoxInboundStaging.stageSecretFilesForTexts",
)(function* (input: {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly threadId: string;
  readonly worktreePath: string | null | undefined;
  readonly texts: ReadonlyArray<string>;
  readonly serverConfigOpt: Option.Option<ServerConfig.ServerConfig["Service"]>;
  readonly fileSystemOpt: Option.Option<FileSystem.FileSystem>;
}) {
  const hostSecretsDir = Option.isSome(input.serverConfigOpt)
    ? input.serverConfigOpt.value.secretsDir
    : null;
  const hostPrefix =
    hostSecretsDir !== null
      ? `${hostSecretsDir.replaceAll("\\", "/").replace(/\/+$/, "")}/files/`
      : null;
  const remoteSecretsDir =
    (input.manager.remoteSecretsDir || DEFAULT_REMOTE_SECRETS_DIR).replace(/\/+$/, "") ||
    DEFAULT_REMOTE_SECRETS_DIR;
  const remotePrefix = `${remoteSecretsDir}/request-secrets/`;

  const extracted = extractSecretFileNames(input.texts, hostPrefix, remotePrefix);
  if (extracted.allNames.length === 0) {
    return {
      rewrite: (text: string) => text,
      noteForText: (_text: string): string | null => null,
      fullNote: null as string | null,
    };
  }

  const result = yield* input.manager.stageSecretFilesForThread(
    input.threadId,
    extracted.allNames,
    input.worktreePath,
    hostSecretsDir !== null ? { secretsDir: hostSecretsDir } : undefined,
  );

  if (result.isSessionBox) {
    if (result.missing.length > 0 || result.failed.length > 0) {
      yield* Effect.logWarning(
        "Session Box inbound secret file staging had missing or failed files",
        {
          threadId: input.threadId,
          stagedCount: result.staged.size,
          missingCount: result.missing.length,
          failedCount: result.failed.length,
        },
      );
    }
    const rewrite = (text: string): string => {
      let next = text;
      if (hostPrefix !== null && result.staged.size > 0) {
        next = rewriteSecretPathsForPrefix(next, hostPrefix, result.staged);
      }
      if (result.staged.size > 0) {
        next = rewriteSecretPathsForPrefix(next, remotePrefix, result.staged);
      }
      return next;
    };
    const fullNote = formatSecretStagingNotes(result);
    const noteForText = (text: string): string | null => {
      if (fullNote === null) return null;
      const textNames = new Set(extractSecretFileNames([text], hostPrefix, remotePrefix).allNames);
      return formatSecretStagingNotes({
        missing: result.missing.filter((name) => textNames.has(name)),
        failed: result.failed.filter((entry) => textNames.has(entry.fileName)),
      });
    };
    return { rewrite, noteForText, fullNote };
  }

  // Box -> local thread fallback: rewrite `/run/t4-secrets/request-secrets/<32-hex>` to
  // `<secretsDir>/files/<32-hex>` when that regular non-symlink host file exists on mserv.
  const localRewrites = new Map<string, string>();
  if (extracted.remoteNames.size > 0 && hostPrefix !== null && Option.isSome(input.fileSystemOpt)) {
    const fs = input.fileSystemOpt.value;
    const filesDir = hostPrefix.slice(0, -1);
    const dirStat = yield* fs.lstat(filesDir).pipe(Effect.orElseSucceed(() => null));
    if (dirStat !== null && dirStat.type === "Directory") {
      for (const fileName of extracted.remoteNames) {
        const localPath = `${hostPrefix}${fileName}`;
        const fileStat = yield* fs.lstat(localPath).pipe(Effect.orElseSucceed(() => null));
        if (fileStat !== null && fileStat.type === "File") {
          localRewrites.set(fileName, localPath);
        }
      }
    }
  }
  return {
    rewrite: (text: string) =>
      localRewrites.size > 0
        ? rewriteSecretPathsForPrefix(text, remotePrefix, localRewrites)
        : text,
    noteForText: (_text: string): string | null => null,
    fullNote: null as string | null,
  };
});

/**
 * Stages T3 native `ChatAttachment[]` entries, text-referenced `~/artifacts/...` files,
 * and `request_secret` / pasted secret files onto the thread's EC2 Session Box before
 * turn start or mid-turn steer delivery (and rewrites Box -> local secret paths on mserv).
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

  if (hasSecretFileReferenceText(deliveredText)) {
    const secretStage = yield* stageSecretFilesForTexts({
      manager: input.manager,
      threadId: input.threadId,
      worktreePath: input.worktreePath,
      texts: [deliveredText],
      serverConfigOpt: input.serverConfigOpt,
      fileSystemOpt: input.fileSystemOpt,
    });
    deliveredText = secretStage.rewrite(deliveredText);
    if (secretStage.fullNote !== null) {
      deliveredText =
        deliveredText.length > 0
          ? `${deliveredText}\n\n${secretStage.fullNote}`
          : secretStage.fullNote;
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
 * Stages text-referenced `~/artifacts/...` and secret files from live runtime-request
 * responses (user_input answers and approval feedback) onto the thread's Session Box.
 */
export const stageRuntimeRequestResponseForSessionBox = Effect.fn(
  "sessionBoxInboundStaging.stageRuntimeRequestResponseForSessionBox",
)(function* (input: {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly threadId: string;
  readonly worktreePath: string | null | undefined;
  readonly feedback: string | undefined;
  readonly answers: ProviderUserInputAnswers | undefined;
  readonly serverConfigOpt: Option.Option<ServerConfig.ServerConfig["Service"]>;
  readonly fileSystemOpt: Option.Option<FileSystem.FileSystem>;
}) {
  const artifactCandidateTexts: Array<string> = [];
  const secretCandidateTexts: Array<string> = [];
  const collectText = (text: string) => {
    if (text.includes("/artifacts/")) artifactCandidateTexts.push(text);
    if (hasSecretFileReferenceText(text)) secretCandidateTexts.push(text);
  };
  if (typeof input.feedback === "string") {
    collectText(input.feedback);
  }
  if (input.answers !== undefined) {
    for (const value of Object.values(input.answers)) {
      if (typeof value === "string") {
        collectText(value);
      } else if (Array.isArray(value)) {
        for (const item of value) {
          if (typeof item === "string") collectText(item);
        }
      }
    }
  }
  if (artifactCandidateTexts.length === 0 && secretCandidateTexts.length === 0) {
    return { feedback: input.feedback, answers: input.answers };
  }

  let effectiveFeedback = input.feedback;
  let effectiveAnswers = input.answers;

  if (artifactCandidateTexts.length > 0) {
    const result = yield* input.manager
      .stageReferencedArtifacts(input.threadId, artifactCandidateTexts, input.worktreePath)
      .pipe(Effect.orElseSucceed(() => EMPTY_ARTIFACT_STAGING_RESULT));
    const fullNote = T4SessionBoxManager.formatArtifactStagingNotes(result);
    if (fullNote !== null) {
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

      if (effectiveAnswers !== undefined) {
        const updatedMap = new Map<string, unknown>(Object.entries(effectiveAnswers));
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
            const joined = value
              .filter((item): item is string => typeof item === "string")
              .join("\n");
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
    }
  }

  if (secretCandidateTexts.length > 0) {
    const secretStage = yield* stageSecretFilesForTexts({
      manager: input.manager,
      threadId: input.threadId,
      worktreePath: input.worktreePath,
      texts: secretCandidateTexts,
      serverConfigOpt: input.serverConfigOpt,
      fileSystemOpt: input.fileSystemOpt,
    });
    let appendedSecretNote = false;

    if (typeof effectiveFeedback === "string" && hasSecretFileReferenceText(effectiveFeedback)) {
      const fieldNote = secretStage.noteForText(effectiveFeedback);
      effectiveFeedback = secretStage.rewrite(effectiveFeedback);
      if (fieldNote !== null) {
        effectiveFeedback = `${effectiveFeedback}\n\n${fieldNote}`;
        appendedSecretNote = true;
      }
    }

    if (effectiveAnswers !== undefined) {
      const updatedMap = new Map<string, unknown>(Object.entries(effectiveAnswers));
      let mutatedAnswers = false;
      for (const [questionId, value] of updatedMap) {
        if (typeof value === "string" && hasSecretFileReferenceText(value)) {
          const fieldNote = secretStage.noteForText(value);
          let nextValue = secretStage.rewrite(value);
          if (fieldNote !== null) {
            nextValue = `${nextValue}\n\n${fieldNote}`;
            appendedSecretNote = true;
          }
          if (nextValue !== value) {
            updatedMap.set(questionId, nextValue);
            mutatedAnswers = true;
          }
        } else if (Array.isArray(value)) {
          const joined = value
            .filter((item): item is string => typeof item === "string")
            .join("\n");
          if (hasSecretFileReferenceText(joined)) {
            const fieldNote = secretStage.noteForText(joined);
            let arrayChanged = false;
            const rewrittenItems = value.map((item) => {
              if (typeof item !== "string" || !hasSecretFileReferenceText(item)) return item;
              const rewritten = secretStage.rewrite(item);
              if (rewritten !== item) arrayChanged = true;
              return rewritten;
            });
            if (fieldNote !== null) {
              rewrittenItems.push(fieldNote);
              arrayChanged = true;
              appendedSecretNote = true;
            }
            if (arrayChanged) {
              updatedMap.set(questionId, rewrittenItems);
              mutatedAnswers = true;
            }
          }
        }
      }
      if (mutatedAnswers) {
        effectiveAnswers = Object.fromEntries(updatedMap);
      }
    }

    if (!appendedSecretNote && secretStage.fullNote !== null) {
      if (typeof effectiveFeedback === "string" && hasSecretFileReferenceText(effectiveFeedback)) {
        effectiveFeedback = `${effectiveFeedback}\n\n${secretStage.fullNote}`;
      } else if (effectiveAnswers !== undefined) {
        const updatedMap = new Map<string, unknown>(Object.entries(effectiveAnswers));
        for (const [questionId, value] of updatedMap) {
          if (typeof value === "string" && hasSecretFileReferenceText(value)) {
            updatedMap.set(questionId, `${value}\n\n${secretStage.fullNote}`);
            effectiveAnswers = Object.fromEntries(updatedMap);
            break;
          }
          if (
            Array.isArray(value) &&
            value.some((item) => typeof item === "string" && hasSecretFileReferenceText(item))
          ) {
            updatedMap.set(questionId, [...value, secretStage.fullNote]);
            effectiveAnswers = Object.fromEntries(updatedMap);
            break;
          }
        }
      }
    }
  }

  return { feedback: effectiveFeedback, answers: effectiveAnswers };
});
