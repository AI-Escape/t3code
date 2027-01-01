/**
 * t4 fork (AI-819): finds the `~/artifacts` files a message to the user links to. `share` on a
 * Session Box prints a `/dl/` link at once, but a file over 16 MB reaches mserv only when asked for.
 */
import type { OrchestrationV2TurnItem, OrchestrationV2UserInputQuestion } from "@t3tools/contracts";
import { sentMessageFromToolItem } from "@t3tools/shared/toolOutput";

import { normalizeSafeArtifactRelPath } from "./sessionBoxArtifactRules.ts";

const MAX_LINKED_FILES = 20;

/** The text of one path: up to a space, a quote, a bracket of another kind or an unopened `)`. */
function pathText(text: string, start: number): string {
  let depth = 0;
  for (let at = start; at < text.length; at += 1) {
    const char = text[at]!;
    if (/[\s"`<>|]/.test(char)) return text.slice(start, at);
    if (char === "(") depth += 1;
    else if (char === ")" && --depth < 0) return text.slice(start, at);
  }
  return text.slice(start);
}

/** A path inside backticks, quotes or `<...>`, which may hold spaces. */
function delimitedText(text: string, linkStart: number, start: number): string | null {
  const close = { "`": "`", '"': '"', "<": ">" }[text[linkStart - 1] ?? ""];
  if (close === undefined) return null;
  const end = text.indexOf(close, start);
  const found = end === -1 ? "" : text.slice(start, end);
  return found.includes("\n") ? null : found;
}

/** What a piece of text may name, likeliest first: as written, decoded, without `#L10`, `?x`, `:12`. */
function possiblePaths(raw: string): Array<string> {
  const plain = raw.replace(/[.,;:!?*_'\]}]+$/, "");
  const found = new Set<string>();
  for (const text of [
    raw,
    plain,
    plain.replace(/[?#].*$/, ""),
    plain.replace(/(?::\d+){1,2}$/, ""),
  ]) {
    let decoded: string | null = null;
    try {
      decoded = decodeURIComponent(text);
    } catch {
      // Not an encoded link: a file name may hold a bare `%`.
    }
    for (const path of [text, decoded]) {
      const safe = path === null ? null : normalizeSafeArtifactRelPath(path);
      if (safe !== null) found.add(safe);
    }
  }
  return [...found];
}

/** For each linked file, the paths below `~/artifacts` it may stand for. */
export function findArtifactLinks(
  texts: ReadonlyArray<string>,
  options: { readonly client: string; readonly homeDir: string },
): ReadonlyArray<ReadonlyArray<string>> {
  const roots = ["~", "/home/max", options.homeDir.replace(/\/+$/, "")].map(
    (home) => `${home}/artifacts/`,
  );
  const prefixes = [...new Set([`/dl/${options.client}/`, ...roots])];
  const links = new Map<string, ReadonlyArray<string>>();
  for (const text of texts) {
    for (const prefix of prefixes) {
      for (let at = text.indexOf(prefix); at !== -1; at = text.indexOf(prefix, at + 1)) {
        const start = at + prefix.length;
        const delimited = delimitedText(text, at, start);
        const paths = [
          ...new Set([
            ...(delimited === null ? [] : possiblePaths(delimited)),
            ...possiblePaths(pathText(text, start)),
          ]),
        ];
        if (paths.length > 0) links.set(paths[0]!, paths);
        if (links.size >= MAX_LINKED_FILES) return [...links.values()];
      }
    }
  }
  return [...links.values()];
}

export const questionTexts = (
  questions: ReadonlyArray<Pick<OrchestrationV2UserInputQuestion, "question" | "options">>,
): ReadonlyArray<string> =>
  questions.flatMap(({ question, options }) => [
    question,
    ...options.flatMap(({ description, preview }) => [description, preview ?? ""]),
  ]);

/** What a stored item shows the user: a finished reply, a question card or a sent message. */
export function textsShownToUser(item: OrchestrationV2TurnItem): ReadonlyArray<string> {
  switch (item.type) {
    case "assistant_message":
      return item.streaming ? [] : [item.text];
    case "user_input_request":
      return questionTexts(item.questions);
    case "dynamic_tool":
      return [sentMessageFromToolItem(item) ?? ""];
    default:
      return [];
  }
}
