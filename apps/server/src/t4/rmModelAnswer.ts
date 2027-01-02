/**
 * t4 fork (AI-871): reads which model an answer to a stopped release manager's card asks for.
 * Only a sentence that is nothing but the command counts. A switch nobody asked for is worse than
 * asking once more, so everything else stays a note.
 */
import type { ModelSelection } from "@t3tools/contracts";

import {
  describeModel,
  effortOf,
  type RmModel,
  type RmModels,
  switchLabel,
  timedSwitchLabel,
  withEffort,
} from "./rmModels.ts";

export interface RmModelPick {
  readonly model: RmModel;
  readonly selection: ModelSelection;
  /** `GPT-6.2 Sol, high` */
  readonly label: string;
  /** `1:00 AM PT` when the card's option for that time was picked; null for a switch now. */
  readonly at: string | null;
}

export type RmModelAnswer = {
  /** The user's words without the command. */
  readonly note: string;
} & (
  | { readonly kind: "none" }
  /** Names a model or a switch, but not as one clear command. */
  | { readonly kind: "unclear" }
  | { readonly kind: "pick"; readonly pick: RmModelPick }
  /** A clear command that can't be followed, and why. */
  | { readonly kind: "refused"; readonly reason: string }
);

/** Names people use for models, also of a provider this client does not have. */
const FAMILIES = ["opus", "fable", "sonnet", "haiku", "sol", "astra", "luna", "terra", "neon"];
const BRAND_DRIVERS: Readonly<Record<string, string>> = {
  claude: "claudeAgent",
  anthropic: "claudeAgent",
  gpt: "codex",
  codex: "codex",
  openai: "codex",
  gemini: "antigravity",
  google: "antigravity",
  antigravity: "antigravity",
};
const EFFORT_ALIASES: Readonly<Record<string, string>> = {
  "extra high": "xhigh",
  "x-high": "xhigh",
  maximum: "max",
};

const BRAND = `(?:${Object.keys(BRAND_DRIVERS).join("|")})`;
const VERSION = String.raw`\d+(?:[.-]\d+)?`;
const EFFORT = `(?:low|medium|high|xhigh|x-high|extra high|max|maximum|ultra)`;

const sentencePattern = (families: ReadonlyArray<string>) =>
  new RegExp(
    [
      // "No, switch" asks for it; "no switch" does not.
      String.raw`^(?:(?:ok|okay|yes|alright|right|please|so|then|now|and|just|let'?s),?\s+|no,\s+)*`,
      String.raw`(?:(?:switch|change|move|swap|set|put|go)(?:\s+(?:it|this|over|back|the|release|manager|rm|model))*\s+(?:to|onto|on|with)\s+`,
      String.raw`|(?:use|try|continue|resume|restart|run|carry on|go on|keep going)(?:\s+(?:it|this|the|release|manager|rm))*(?:\s+(?:on|with))?\s+)?`,
      String.raw`(?:the\s+)?(?:(?<brand>${BRAND})[\s-]*)?(?:(?<before>${VERSION})[\s-]*)?(?<family>${families.join("|")})`,
      String.raw`(?:[\s-]*(?<after>${VERSION}))?`,
      String.raw`(?:\s*[,·:(-]?\s*(?:(?:at|with|on)\s+)?(?<effort>${EFFORT})(?:\s+(?:effort|reasoning))?\)?)?`,
      String.raw`(?:\s+on\s+(?<on>${BRAND}))?`,
      String.raw`(?:,?\s+(?:please|now|right now|right away|instead|for now|pls|thanks|thank you))*\s*[.!]*$`,
    ].join(""),
    "i",
  );

/** A sentence beside a typed command that can take it back or attach a condition to it. */
const TAKES_BACK =
  /^(?:but|only (?:if|when|once|after|for)|unless|if|when|once|after|until|not|never ?mind|actually|wait|hold on|cancel|or|maybe)\b/i;
const MENTIONS_SWITCH = /\b(?:switch|switching|switched|change (?:the |its )?model)\b/i;

/** How the dashboard sends "Ask first": a question to the release manager, never a command. */
const ASKS_FIRST = /^Before I answer your question, I need more context:/m;

const QUOTED = "\u0000";
/** Quoted words are someone else's. Each quote becomes one mark no command can contain. */
const withoutQuotes = (text: string): string =>
  text
    .replace(/```[\s\S]*?(?:```|$)/g, QUOTED)
    .replace(/^[ \t]*>.*$/gm, QUOTED)
    .replace(/"[^"]*"|“[^”]*”|„[^“”]*[“”]|«[^»]*»|`[^`]*`|‘[^’]*’/g, QUOTED)
    .replace(/(^|[\s(:])'[^'\n]*'(?=[\s).,!?:]|$)/g, `$1${QUOTED}`);

const sentencesOf = (text: string): ReadonlyArray<string> =>
  text
    .split(/\n+|(?<=[.!?;])\s+/)
    .map((sentence) => sentence.trim())
    .filter((sentence) => sentence.length > 0);

const MAX_COMMAND_LENGTH = 120;
const withoutBullet = (sentence: string): string =>
  sentence.length > MAX_COMMAND_LENGTH ? "" : sentence.trim().replace(/^(?:[-*•]|\d+[.)])\s+/, "");

const sameVersion = (wanted: string, version: string) => wanted.replaceAll("-", ".") === version;

const compareVersions = (left: string, right: string): number => {
  const [a, b] = [left, right].map((version) => version.split(".").map(Number)) as [
    Array<number>,
    Array<number>,
  ];
  return (a[0] ?? 0) - (b[0] ?? 0) || (a[1] ?? 0) - (b[1] ?? 0);
};

interface Wanted {
  readonly model: RmModel;
  readonly effort: string | undefined;
}

const pickOf = (
  { model, effort }: Wanted,
  at: string | null,
): RmModelPick | { readonly reason: string } => {
  const selection = effort === undefined ? model.selection : withEffort(model, effort);
  if (selection === null) {
    return {
      reason: `${model.name} has no effort "${effort}". It has ${model.efforts.join(", ") || "none to choose"}.`,
    };
  }
  return { model, selection, label: describeModel(model.name, effortOf(selection)), at };
};

const resolve = (
  models: RmModels,
  match: NonNullable<RegExpExecArray["groups"]>,
): Wanted | { readonly reason: string } => {
  const family = match.family!.toLowerCase();
  const version = match.before ?? match.after;
  const drivers = [match.brand, match.on].flatMap((brand) =>
    brand === undefined ? [] : [BRAND_DRIVERS[brand.toLowerCase()]],
  );
  const model = models.all
    .filter(
      (entry) =>
        entry.family === family &&
        (version === undefined || sameVersion(version, entry.version)) &&
        drivers.every((driver) => driver === entry.driver),
    )
    .toSorted((left, right) => compareVersions(right.version, left.version))[0];
  if (model === undefined) {
    const asked = [match.brand, match.before, match.family, match.after].filter(Boolean).join(" ");
    return { reason: `"${asked}" is not a model this release manager can run on.` };
  }
  const effort = match.effort?.toLowerCase();
  return { model, effort: effort === undefined ? undefined : (EFFORT_ALIASES[effort] ?? effort) };
};

/**
 * `text` is the answer without the card's own Wait or Retry option; `picked` is the model chosen in
 * the dashboard's Model list. The same model from both is one choice. A picked model stands whatever
 * the note below it says, as a note can name models or begin with "If".
 */
export const readRmModelAnswer = (input: {
  readonly text: string;
  readonly picked?: { readonly model: string; readonly effort: string } | undefined;
  readonly models: RmModels;
}): RmModelAnswer => {
  const { models } = input;
  const families = [...new Set([...FAMILIES, ...models.all.map((model) => model.family)])].filter(
    (family) => /^[a-z]+$/.test(family),
  );
  const pattern = sentencePattern(families);
  const namesModel = new RegExp(String.raw`\b(?:${families.join("|")})\b|\bgpt-?\s?\d`, "i");

  const [firstLine = "", ...below] = input.text.replace(/\r\n?/g, "\n").split("\n");
  const label = firstLine.trim().replace(/ \(Recommended\)$/, "");
  const at = /^At (.+? PT), /.exec(label)?.[1] ?? null;
  const option = models.all.find(
    (model) => label === (at === null ? switchLabel(model) : timedSwitchLabel(model, at)),
  );
  const text = option === undefined ? input.text : below.join("\n").trim();
  const readable = ASKS_FIRST.test(text)
    ? ""
    : withoutQuotes(text.replace(/\r\n?/g, "\n").replaceAll("’", "'"));
  const commands: Array<NonNullable<RegExpExecArray["groups"]>> = [];
  const rest: Array<string> = [];
  let introducesQuote = false;
  for (const sentence of sentencesOf(readable)) {
    const groups = introducesQuote ? undefined : pattern.exec(withoutBullet(sentence))?.groups;
    if (groups === undefined) rest.push(sentence);
    else commands.push(groups);
    introducesQuote = sentence.endsWith(":");
  }
  const unclear =
    rest.some((sentence) => MENTIONS_SWITCH.test(sentence) || namesModel.test(sentence)) ||
    (commands.length > 0 &&
      (rest.some((sentence) => TAKES_BACK.test(sentence)) ||
        // A mark that is left over opened a quote which never closed.
        /["“”„«»`]/.test(readable)));

  const wanted: Array<Wanted> = [];
  let refused: string | undefined;
  if (input.picked !== undefined) {
    const { model: slug, effort } = input.picked;
    const model = models.all.find((entry) => entry.selection.model === slug);
    if (model === undefined) refused = `${slug} is not a model this release manager can run on.`;
    else wanted.push({ model, effort: effort || undefined });
  }
  if (option !== undefined) {
    wanted.push({ model: option, effort: effortOf(option.selection) ?? undefined });
  }
  if (!unclear) {
    for (const groups of commands) {
      const resolved = resolve(models, groups);
      if ("reason" in resolved) refused ??= resolved.reason;
      else wanted.push(resolved);
    }
  }
  const note = (unclear ? text : noteWithout(text, pattern, commands.length > 0)).trim();
  if (refused !== undefined) return { kind: "refused", reason: refused, note };
  if (wanted.length === 0) return { kind: unclear ? "unclear" : "none", note };

  const model = wanted[0]!.model;
  // The Model list shows the card's choice first, so an effort picked there corrects it.
  const pickedEffort = input.picked?.effort;
  const efforts = pickedEffort
    ? [pickedEffort]
    : [...new Set(wanted.flatMap(({ effort }) => (effort === undefined ? [] : [effort])))];
  const names = [...new Set(wanted.map((entry) => entry.model.name))];
  if (names.length > 1) {
    return { kind: "refused", reason: `You chose ${names.join(" and ")}. Choose one.`, note };
  }
  if (efforts.length > 1) {
    return {
      kind: "refused",
      reason: `You chose ${model.name} at ${efforts.join(" and ")}. Choose one.`,
      note,
    };
  }
  const pick = pickOf({ model, effort: efforts[0] }, option === undefined ? null : at);
  return "reason" in pick
    ? { kind: "refused", reason: pick.reason, note }
    : { kind: "pick", pick, note };
};

/** The user's own text, line by line, without the sentences that were the command. */
const noteWithout = (text: string, pattern: RegExp, hasCommand: boolean): string =>
  !hasCommand
    ? text
    : text
        .replace(/\r\n?/g, "\n")
        .split("\n")
        .map((line) =>
          line
            .split(/(?<=[.!?;])\s+/)
            .filter((sentence) => !pattern.test(withoutBullet(sentence).replaceAll("’", "'")))
            .join(" "),
        )
        .join("\n")
        .replace(/\n{3,}/g, "\n\n");
