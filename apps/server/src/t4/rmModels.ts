/**
 * t4 fork (AI-871): the models a stopped release manager can move to, and whether each has quota
 * left. Only its card, a wake that is right at one time (AI-889) and the fallback of standing roles
 * (AI-930) use this: agents and the model pickers keep their own lists.
 */
import {
  isProviderAvailable,
  type ModelSelection,
  type ProjectId,
  ProviderInstanceId,
  resolveProjectProviderInstanceEnabled,
  type ServerProvider,
  type ServerProviderModel,
} from "@t3tools/contracts";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { accountPoolBlockedUntil } from "./limitCapacity.ts";
import * as T4Config from "./T4Config.ts";

/** What the card may list, in this order (AI-576). Any other model must be typed by name. */
const LISTED_FAMILIES = ["opus", "fable", "astra", "neon"];
/** The providers a release manager runs on, and how their model ids begin. */
const DRIVER_PREFIXES: Readonly<Record<string, string>> = {
  claudeAgent: "claude-",
  codex: "gpt-",
  antigravity: "gemini-",
};
const EFFORT_OPTION_IDS = new Set(["effort", "reasoningEffort", "thought_level"]);
const DEFAULT_EFFORT = "high";
/** An older reading says nothing about now. */
const USAGE_FRESH_MS = 60 * 60_000;
const GEMINI_CACHE_MS = 60_000;
/** A reading that fails leaves the last one in use for so long. */
const GEMINI_KEPT_MS = 10 * 60_000;
/** The dashboard finishes a read that took too long here, and has it ready by then. */
const GEMINI_RETRY_MS = 5_000;

export type RmCapacity =
  | { readonly state: "free" | "unknown" }
  | { readonly state: "used-up"; readonly until: number | null }
  | { readonly state: "off"; readonly why: string };

export interface RmModel {
  /** With the effort the client runs this model at. */
  readonly selection: ModelSelection;
  /** As people write it: `Opus 5.6`, `GPT-6.2 Sol`, `Neon 4`. */
  readonly name: string;
  /** `opus` and `5.6`: what a typed name is compared with. */
  readonly family: string;
  readonly version: string;
  readonly driver: string;
  readonly efforts: ReadonlyArray<string>;
  readonly capacity: RmCapacity;
}

export interface RmModels {
  readonly all: ReadonlyArray<RmModel>;
  /** What the card lists: the models with quota left, without the one that stopped. */
  readonly offered: ReadonlyArray<RmModel>;
  /** Of the same models, the used-up one that has quota again first, and when. */
  readonly returning: { readonly model: RmModel; readonly at: number } | null;
  /** Why no model of a provider can run, by its instance: one that is off may list none at all. */
  readonly offProviders: ReadonlyMap<string, string>;
  /** The providers T3 has yet to check, and how their model ids begin: they may list none so far. */
  readonly unchecked: ReadonlyMap<string, string>;
}

/** `opus` and `5.6` of `claude-opus-5-6`. */
export const identityOf = (slug: string) => {
  const bare = slug.toLowerCase().replace(/^(?:claude|gpt|gemini)-/, "");
  const version = /\d+(?:[.-]\d+)*/.exec(bare)?.[0] ?? "";
  return {
    family: bare.replace(version, "").replace(/^-+|-+$/g, ""),
    version: version.replaceAll("-", "."),
  };
};

/** Providers write `Claude Opus 5.6`, `GPT-6.2-Sol` and, for Neon 4, `Gemini Neon`. */
export const modelName = (slug: string, reported?: string): string =>
  slug === "gemini-4-neon"
    ? "Neon 4"
    : (reported ?? slug).replace(/^Claude /, "").replace(/^(GPT-[\d.]+)-/, "$1 ");

export const effortOf = (selection: ModelSelection): string | null => {
  const value = selection.options?.find((option) => EFFORT_OPTION_IDS.has(option.id))?.value;
  return typeof value === "string" ? value : null;
};

export const describeModel = (name: string, effort: string | null): string =>
  effort === null ? name : `${name}, ${effort}`;

/** The card's option for `model`; also how an answer that picked it begins. */
export const switchLabel = (model: RmModel): string =>
  `Switch to ${describeModel(model.name, effortOf(model.selection))}`;

/** The card's option for a model that has quota again at `at`, like `1:00 AM PT`. */
export const timedSwitchLabel = (model: RmModel, at: string): string =>
  `At ${at}, switch to ${describeModel(model.name, effortOf(model.selection))}`;

const effortDescriptor = (model: ServerProviderModel) =>
  model.capabilities?.optionDescriptors?.find(
    (descriptor) => descriptor.type === "select" && EFFORT_OPTION_IDS.has(descriptor.id),
  );

/** `selection` at another effort; null for a model that has none or not this one. */
export const withEffort = (model: RmModel, effort: string): ModelSelection | null =>
  !model.efforts.includes(effort)
    ? null
    : {
        ...model.selection,
        options: (model.selection.options ?? []).map((option) =>
          EFFORT_OPTION_IDS.has(option.id) ? { ...option, value: effort } : option,
        ),
      };

const GeminiStatus = Schema.Struct({
  signedIn: Schema.optional(Schema.NullOr(Schema.Boolean)),
  groups: Schema.optional(
    Schema.Array(
      Schema.Struct({
        windows: Schema.Array(
          Schema.Struct({
            id: Schema.String,
            label: Schema.String,
            usedPercent: Schema.Number,
            resetsAt: Schema.NullOr(Schema.String),
          }),
        ),
      }),
    ),
  ),
});
type GeminiStatus = typeof GeminiStatus.Type;

/** When its own read fails, the dashboard answers without any quota. */
const saysSomething = ({ signedIn, groups }: GeminiStatus): boolean =>
  signedIn === false || (groups ?? []).length > 0;

let geminiReading: { readonly at: number; readonly status: GeminiStatus } | null = null;
let geminiMissedAt = -Infinity;

/**
 * Gemini's quota as the t4 dashboard reads it. T3 reads that only with access to the Google login,
 * which t4's clients do not give it. Null when the dashboard has not answered for a while.
 */
const geminiStatus = Effect.fn("t4.rmModels.geminiStatus")(function* (env: NodeJS.ProcessEnv) {
  const configured = env.T4_UI_URL?.trim().replace(/\/+$/, "");
  const client = yield* Effect.serviceOption(HttpClient.HttpClient);
  if (!configured || Option.isNone(client)) return null;
  const now = yield* Clock.currentTimeMillis;
  const last = geminiReading;
  if (last !== null && now - last.at < GEMINI_CACHE_MS) return last.status;
  const kept = last !== null && now - last.at < GEMINI_KEPT_MS ? last.status : null;
  if (now - geminiMissedAt < GEMINI_RETRY_MS) return kept;
  const isLoopback = /^https?:\/\/(?:127\.0\.0\.1|localhost|\[::1\])/i.test(configured);
  let status: GeminiStatus | null = null;
  // The dashboard's name inside Docker answers in milliseconds; its public address is for the rest.
  for (const base of isLoopback ? [configured] : ["http://t4-ui:7040", configured]) {
    status = yield* client.value.get(`${base}/api/antigravity`).pipe(
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      Effect.flatMap(HttpClientResponse.schemaBodyJson(GeminiStatus)),
      Effect.filterOrFail(saysSomething, () => "no quota in it"),
      Effect.timeout(Duration.millis(1500)),
      Effect.orElseSucceed(() => null),
    );
    if (status !== null) break;
  }
  const readAt = yield* Clock.currentTimeMillis;
  if (status === null) {
    geminiMissedAt = readAt;
    return kept;
  }
  geminiReading = { at: readAt, status };
  return status;
});

const withGeminiStatus = (
  provider: ServerProvider,
  status: GeminiStatus,
  now: number,
): ServerProvider => ({
  ...provider,
  ...(status.signedIn === false ? { auth: { status: "unauthenticated" as const } } : {}),
  usageLimits: {
    checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
    windows: (status.groups ?? []).flatMap((group) =>
      group.windows.map(({ resetsAt, usedPercent, ...window }) => ({
        ...window,
        kind: "other" as const,
        usedPercent: Math.min(100, Math.max(0, usedPercent)),
        ...(resetsAt === null ? {} : { resetsAt }),
      })),
    ),
  },
});

const providerLabel = (driver: string) =>
  driver === "claudeAgent" ? "Claude" : driver === "codex" ? "Codex" : "Gemini";

/** A 5-hour and a weekly limit can both be used up: the model has quota again after the last. */
const usedUpUntil = (provider: ServerProvider, model: string, now: number): number | null => {
  let until = now;
  for (;;) {
    const exhausted = exhaustedUsageWindow(provider, until, model);
    if (exhausted === undefined) return until;
    const resetsAt = Date.parse(exhausted.resetsAt ?? "");
    if (!Number.isFinite(resetsAt)) return null;
    until = resetsAt;
  }
};

/**
 * Whether this is the placeholder T3 holds until the first check. One that is missing reports an
 * error, and Codex that was never set up is signed out. The registry can put a saved sign-in on it.
 */
const isPlaceholder = ({ installed, status, auth }: ServerProvider): boolean =>
  !installed && status === "warning" && auth.status !== "unauthenticated";

const offReason = (
  provider: ServerProvider,
  enabledForProject: boolean,
  isChecked: boolean,
): string | null => {
  const label = providerLabel(provider.driver);
  if (!provider.enabled || provider.status === "disabled") return `${label} is turned off`;
  if (!enabledForProject) return `${label} is turned off for this project`;
  if (!isChecked) return null;
  if (!provider.installed || !isProviderAvailable(provider)) return `${label} is not installed`;
  return provider.auth.status === "unauthenticated" ? `${label} is signed out` : null;
};

const capacityOf = (input: {
  readonly provider: ServerProvider;
  readonly model: string;
  readonly now: number;
  readonly env: NodeJS.ProcessEnv;
}): RmCapacity => {
  const { provider, model, now, env } = input;
  const poolBlockedUntil = accountPoolBlockedUntil(provider.instanceId, model, env);
  if (poolBlockedUntil !== undefined) {
    if (poolBlockedUntil <= now) return { state: "free" };
    return {
      state: "used-up",
      until: Number.isFinite(poolBlockedUntil) ? poolBlockedUntil : null,
    };
  }
  const until = usedUpUntil(provider, model, now);
  if (until !== now) return { state: "used-up", until };
  const limits = provider.usageLimits;
  return provider.status !== "error" &&
    limits !== undefined &&
    limits.unavailable === undefined &&
    limits.windows.length > 0 &&
    now - Date.parse(limits.checkedAt) < USAGE_FRESH_MS
    ? { state: "free" }
    : { state: "unknown" };
};

/**
 * Every model the release manager of `projectId` could run on (null: whatever one project turned
 * off); `current` is never offered.
 */
export const loadRmModels = Effect.fn("t4.rmModels.load")(function* (input: {
  readonly projectId: ProjectId | null;
  readonly current: string;
  readonly env?: NodeJS.ProcessEnv;
}) {
  const env = input.env ?? process.env;
  const now = yield* Clock.currentTimeMillis;
  const registry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  if (Option.isNone(registry)) {
    return {
      all: [],
      offered: [],
      returning: null,
      offProviders: new Map(),
      unchecked: new Map(),
    } as RmModels;
  }
  const settingsService = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const settings = Option.isNone(settingsService)
    ? Option.none()
    : yield* settingsService.value.getSettings.pipe(Effect.option);
  const config = Option.getOrElse(
    yield* Effect.serviceOption(T4Config.T4ServerConfig),
    () => T4Config.defaultT4ServerConfig,
  );
  const presets = [
    ...Object.values(config.launchPresets),
    ...(config.releaseManagerModel === null ? [] : [config.releaseManagerModel]),
  ];

  const all: Array<RmModel> = [];
  const offProviders = new Map<string, string>();
  const unchecked = new Map<string, string>();
  for (const reported of yield* registry.value.getProviders) {
    const prefix = DRIVER_PREFIXES[reported.driver];
    if (prefix === undefined) continue;
    let provider = reported;
    if (reported.driver === "antigravity" && !(reported.usageLimits?.windows.length ?? 0)) {
      const status = yield* geminiStatus(env);
      if (status !== null) provider = withGeminiStatus(reported, status, now);
    }
    const enabledForProject =
      Option.isNone(settings) || input.projectId === null
        ? true
        : resolveProjectProviderInstanceEnabled(
            settings.value,
            input.projectId,
            reported.instanceId,
          );
    const isChecked = !isPlaceholder(reported);
    const why = offReason(provider, enabledForProject, isChecked);
    if (why !== null) offProviders.set(provider.instanceId, why);
    else if (!isChecked) unchecked.set(provider.instanceId, prefix);
    for (const model of provider.models) {
      // Antigravity also resells Claude models, without the quota of the Claude accounts.
      if (
        !model.slug.startsWith(prefix) ||
        all.some((other) => other.selection.model === model.slug)
      )
        continue;
      const preset = presets.find(
        (entry) => entry.instanceId === provider.instanceId && entry.model === model.slug,
      );
      const descriptor = effortDescriptor(model);
      const efforts =
        descriptor?.type === "select" ? descriptor.options.map((option) => option.id) : [];
      const effort = efforts.includes(DEFAULT_EFFORT)
        ? DEFAULT_EFFORT
        : descriptor?.type === "select"
          ? (descriptor.options.find((option) => option.isDefault)?.id ?? efforts[0])
          : undefined;
      const derived =
        descriptor === undefined || effort === undefined
          ? undefined
          : [{ id: descriptor.id, value: effort }];
      const options = preset?.options ?? derived;
      const capacity = capacityOf({ provider, model: model.slug, now, env });
      all.push({
        selection: {
          instanceId: ProviderInstanceId.make(provider.instanceId),
          model: model.slug,
          ...(options === undefined ? {} : { options }),
        },
        name: modelName(model.slug, model.name),
        ...identityOf(model.slug),
        driver: provider.driver,
        efforts,
        capacity:
          why !== null
            ? { state: "off", why }
            : // Quota left does not tell whether it can run.
              !isChecked && capacity.state === "free"
              ? { state: "unknown" }
              : capacity,
      });
    }
  }
  const listed = LISTED_FAMILIES.flatMap((family) => {
    const preset = presets.find((entry) => identityOf(entry.model).family === family);
    const model = all.find((entry) => entry.selection.model === preset?.model);
    return model !== undefined && model.selection.model !== input.current ? [model] : [];
  });
  const returning = listed
    .flatMap((model) =>
      model.capacity.state === "used-up" && model.capacity.until !== null
        ? [{ model, at: model.capacity.until }]
        : [],
    )
    .toSorted((left, right) => left.at - right.at)[0];
  return {
    all,
    offered: listed.filter((model) => model.capacity.state === "free"),
    returning: returning ?? null,
    offProviders,
    unchecked,
  } as RmModels;
});
