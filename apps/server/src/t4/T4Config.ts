// oxlint-disable effecttsgo/process-env-in-effect -- t4 settings come from the client container's env.
/**
 * t4 fork: configuration for t4's session tooling, read once at startup from
 * the JSON file named by `T4_SERVER_CONFIG` (absent: defaults below). Kept
 * out of T3's settings schema so upstream settings changes never conflict.
 */
import { ModelSelection } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

export const T4WorktreeNaming = Schema.Literals(["branch", "issueId"]);

/** A model and its effort by their ids, the shape of t4's `review-models.json`. */
export const RoleFallback = Schema.Struct({ model: Schema.String, effort: Schema.String });
export type RoleFallback = typeof RoleFallback.Type;

export const T4ServerConfigJson = Schema.Struct({
  /** Release managers: thread title prefix and the selection they always run on. */
  releaseManager: Schema.optional(
    Schema.Struct({
      titlePrefix: Schema.optional(Schema.String),
      model: Schema.optional(Schema.NullOr(ModelSelection)),
      /** AI-140: compact a release manager's provider session at this many tokens (null: provider default). */
      compactAtTokens: Schema.optional(Schema.NullOr(Schema.Number)),
    }),
  ),
  /**
   * AI-181: compaction points for threads without one of their own (0 or null: the provider's
   * default), and the context below which an idle Claude thread is not compacted before its
   * prompt cache expires.
   */
  compaction: Schema.optional(
    Schema.Struct({
      defaultAtTokens: Schema.optional(Schema.NullOr(Schema.Number)),
      standingAtTokens: Schema.optional(Schema.NullOr(Schema.Number)),
      pmAtTokens: Schema.optional(Schema.NullOr(Schema.Number)),
      idleMinTokens: Schema.optional(Schema.NullOr(Schema.Number)),
    }),
  ),
  /** AI-930: what standing roles fall back to, in order, until the user saves a list of their own. */
  roleFallbacks: Schema.optional(Schema.Array(RoleFallback)),
  /** `issueId`: worktrees at `<worktrees>/<issue id or slug>` (t4); `branch`: upstream. */
  worktreeNaming: Schema.optional(T4WorktreeNaming),
  /** Named model selections for launches (the dashboard's Linear spawn presets). */
  launchPresets: Schema.optional(Schema.Record(Schema.String, ModelSelection)),
  stallRecovery: Schema.optional(
    Schema.Struct({
      enabled: Schema.optional(Schema.Boolean),
      silenceMinutes: Schema.optional(Schema.Number),
      repeatHours: Schema.optional(Schema.Number),
    }),
  ),
  /** Directory of the old thread tools' JSON state, imported once into t4's tables. */
  legacyStateDir: Schema.optional(Schema.NullOr(Schema.String)),
  /** Script run in a worktree to retire its dev footprint (glob, relative to the worktree). */
  devRetireGlob: Schema.optional(Schema.NullOr(Schema.String)),
});
export type T4ServerConfigJson = typeof T4ServerConfigJson.Type;

export interface T4ServerConfigShape {
  readonly releaseManagerTitlePrefix: string;
  readonly releaseManagerModel: ModelSelection | null;
  readonly releaseManagerCompactAtTokens: number | null;
  /** Every thread without a point of its own. */
  readonly compactAtTokens: number | null;
  /** Standing roles without their own `compactAtTokens`. */
  readonly standingCompactAtTokens: number | null;
  readonly pmCompactAtTokens: number | null;
  readonly idleCompactionMinTokens: number | null;
  readonly roleFallbacks: ReadonlyArray<RoleFallback>;
  readonly worktreeNaming: "branch" | "issueId";
  readonly launchPresets: Readonly<Record<string, ModelSelection>>;
  readonly stallRecovery: {
    readonly enabled: boolean;
    readonly silenceMinutes: number;
    readonly repeatHours: number;
  };
  readonly legacyStateDir: string | null;
  readonly devRetireGlob: string | null;
}

const DEFAULT_STANDING_COMPACT_AT_TOKENS = 150_000;

export const defaultT4ServerConfig: T4ServerConfigShape = {
  releaseManagerTitlePrefix: "Release manager",
  releaseManagerModel: null,
  releaseManagerCompactAtTokens: null,
  // AI-180: 7 days of usa-rs replayed, compacting at 250k cost ~44% less than at ~966k.
  compactAtTokens: 250_000,
  standingCompactAtTokens: DEFAULT_STANDING_COMPACT_AT_TOKENS,
  pmCompactAtTokens: DEFAULT_STANDING_COMPACT_AT_TOKENS,
  // Claude Code's own floor for idle compaction; below it a cold re-read costs little.
  idleCompactionMinTokens: 100_000,
  roleFallbacks: [],
  worktreeNaming: "branch",
  launchPresets: {},
  stallRecovery: { enabled: false, silenceMinutes: 15, repeatHours: 6 },
  legacyStateDir: null,
  devRetireGlob: null,
};

export function resolveT4ServerConfig(json: T4ServerConfigJson): T4ServerConfigShape {
  const d = defaultT4ServerConfig;
  const standingCompactAtTokens =
    json.compaction?.standingAtTokens === undefined
      ? d.standingCompactAtTokens
      : json.compaction.standingAtTokens;
  return {
    releaseManagerTitlePrefix: json.releaseManager?.titlePrefix ?? d.releaseManagerTitlePrefix,
    releaseManagerModel: json.releaseManager?.model ?? d.releaseManagerModel,
    releaseManagerCompactAtTokens:
      json.releaseManager?.compactAtTokens ?? d.releaseManagerCompactAtTokens,
    compactAtTokens:
      json.compaction?.defaultAtTokens === undefined
        ? d.compactAtTokens
        : json.compaction.defaultAtTokens,
    standingCompactAtTokens,
    pmCompactAtTokens:
      json.compaction?.pmAtTokens === undefined
        ? standingCompactAtTokens
        : json.compaction.pmAtTokens,
    idleCompactionMinTokens:
      json.compaction?.idleMinTokens === undefined
        ? d.idleCompactionMinTokens
        : json.compaction.idleMinTokens,
    roleFallbacks: json.roleFallbacks ?? d.roleFallbacks,
    worktreeNaming: json.worktreeNaming ?? d.worktreeNaming,
    launchPresets: json.launchPresets ?? d.launchPresets,
    stallRecovery: {
      enabled: json.stallRecovery?.enabled ?? d.stallRecovery.enabled,
      silenceMinutes: json.stallRecovery?.silenceMinutes ?? d.stallRecovery.silenceMinutes,
      repeatHours: json.stallRecovery?.repeatHours ?? d.stallRecovery.repeatHours,
    },
    legacyStateDir: json.legacyStateDir ?? d.legacyStateDir,
    devRetireGlob: json.devRetireGlob ?? d.devRetireGlob,
  };
}

export class T4ServerConfig extends Context.Service<T4ServerConfig, T4ServerConfigShape>()(
  "t3/t4/T4Config/T4ServerConfig",
) {}

const decodeConfig = Schema.decodeUnknownEffect(Schema.fromJsonString(T4ServerConfigJson));

export const layer = Layer.effect(
  T4ServerConfig,
  Effect.gen(function* () {
    const path = process.env.T4_SERVER_CONFIG?.trim();
    if (!path) return defaultT4ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const text = yield* fileSystem.readFileString(path).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("t4 server config unreadable; using defaults", { path, cause }),
      ),
      Effect.orElseSucceed(() => undefined),
    );
    if (text === undefined) return defaultT4ServerConfig;
    const json = yield* decodeConfig(text).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("t4 server config invalid; using defaults", { path, cause }),
      ),
      Effect.orElseSucceed(() => ({}) as T4ServerConfigJson),
    );
    return resolveT4ServerConfig(json);
  }),
);
