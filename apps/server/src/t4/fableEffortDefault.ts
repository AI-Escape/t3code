/**
 * t4 fork: Fable defaults to high (AI-78) and Opus 5.5 defaults to xhigh (AI-251). Upstream's
 * manifest says medium and replaces the bundle when newer, so this runs on every manifest T3 loads.
 */
import type { ModelManifestData } from "../provider/ModelManifest.ts";
import { isFableModel } from "./claudeAccounts.ts";

const CLAUDE_PROVIDER = "claudeAgent";
const T4_FABLE_DEFAULT_EFFORT = "high";
const T4_OPUS_5_5_SLUG = "claude-opus-5-5";
const T4_OPUS_5_5_DEFAULT_EFFORT = "xhigh";

type Profile = ModelManifestData["providers"] extends infer P
  ? P extends Readonly<Record<string, { readonly profiles: Readonly<Record<string, infer R>> }>>
    ? R
    : never
  : never;
type Descriptor = NonNullable<NonNullable<Profile["capabilities"]>["optionDescriptors"]>[number];

const withDefault = (descriptor: Descriptor, effort: string): Descriptor =>
  descriptor.id !== "effort" ||
  descriptor.type !== "select" ||
  !descriptor.options.some((option) => option.id === effort)
    ? descriptor
    : {
        ...descriptor,
        options: descriptor.options.map(({ isDefault: _isDefault, ...option }) =>
          option.id === effort ? { ...option, isDefault: true } : option,
        ),
      };

export function applyT4FableEffortDefault(
  manifest: ModelManifestData,
  effort: string = T4_FABLE_DEFAULT_EFFORT,
): ModelManifestData {
  const catalog = manifest.providers?.[CLAUDE_PROVIDER];
  if (!catalog) return manifest;
  const profileEffort = new Map<string, string>();
  for (const model of catalog.models) {
    if (model.profile === undefined) continue;
    if (isFableModel(model.slug)) {
      profileEffort.set(model.profile, effort);
    } else if (model.slug === T4_OPUS_5_5_SLUG) {
      profileEffort.set(model.profile, T4_OPUS_5_5_DEFAULT_EFFORT);
    }
  }
  if (profileEffort.size === 0) return manifest;
  const profiles = Object.fromEntries(
    Object.entries(catalog.profiles).map(([name, profile]): [string, Profile] => {
      const targetEffort = profileEffort.get(name);
      const capabilities = profile.capabilities;
      const descriptors = capabilities?.optionDescriptors;
      if (targetEffort === undefined || !capabilities || !descriptors) return [name, profile];
      return [
        name,
        {
          ...profile,
          capabilities: {
            ...capabilities,
            optionDescriptors: descriptors.map((d) => withDefault(d, targetEffort)),
          },
        },
      ];
    }),
  );
  return {
    ...manifest,
    providers: { ...manifest.providers, [CLAUDE_PROVIDER]: { ...catalog, profiles } },
  };
}
