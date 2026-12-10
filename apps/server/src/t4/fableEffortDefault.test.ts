import { assert, describe, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProviderDriverKind } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import bundledManifestJson from "../provider/model-manifest.json" with { type: "json" };
import {
  BUNDLED_MODEL_MANIFEST,
  make as makeModelManifest,
  resolveProviderCatalog,
  type ModelManifestData,
} from "../provider/ModelManifest.ts";
import {
  resolveClaudeCatalogEffort,
  resolveClaudeModelCatalog,
} from "../provider/ClaudeModelCatalog.ts";
import { applyT4FableEffortDefault } from "./fableEffortDefault.ts";

const CLAUDE = ProviderDriverKind.make("claudeAgent");
const rawBundledManifest = bundledManifestJson as unknown as ModelManifestData;

const effortOf = (manifest: ModelManifestData, model: string, explicit?: string) =>
  resolveClaudeCatalogEffort(
    resolveClaudeModelCatalog(resolveProviderCatalog(manifest, CLAUDE) ?? undefined),
    model,
    explicit,
  );

describe("t4 Claude effort defaults", () => {
  it("defaults Opus 5.5 to xhigh and Fable to high in the bundled manifest; other models keep theirs", () => {
    // Upstream's file marks medium for both Opus 5.5 and Fable.
    assert.strictEqual(effortOf(rawBundledManifest, "claude-opus-5-5"), "medium");
    assert.strictEqual(effortOf(rawBundledManifest, "claude-fable-5-2"), "medium");

    assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "claude-opus-5-5"), "xhigh");
    assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "opus"), "xhigh");
    assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "claude-fable-5-2"), "high");
    assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "fable"), "high");

    const opusEffortDescriptor = BUNDLED_MODEL_MANIFEST.providers?.claudeAgent?.profiles[
      "opus-5-5"
    ]?.capabilities?.optionDescriptors?.find((d) => d.id === "effort");
    assert.strictEqual(opusEffortDescriptor?.type, "select");
    if (opusEffortDescriptor?.type === "select") {
      assert.deepStrictEqual(
        opusEffortDescriptor.options.filter((o) => o.isDefault).map((o) => o.id),
        ["xhigh"],
      );
    }

    for (const untouched of ["claude-sonnet-5-5", "claude-opus-5", "claude-haiku-5-5"]) {
      assert.strictEqual(
        effortOf(BUNDLED_MODEL_MANIFEST, untouched),
        effortOf(rawBundledManifest, untouched),
      );
    }

    // Explicit effort selections still win.
    for (const chosen of ["high", "medium", "low"]) {
      assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "claude-opus-5-5", chosen), chosen);
    }
    assert.strictEqual(effortOf(BUNDLED_MODEL_MANIFEST, "claude-fable-5-2", "low"), "low");
  });

  it("applies the same defaults directly through applyT4FableEffortDefault", () => {
    const applied = applyT4FableEffortDefault(rawBundledManifest);
    assert.strictEqual(effortOf(applied, "claude-opus-5-5"), "xhigh");
    assert.strictEqual(effortOf(applied, "opus"), "xhigh");
    assert.strictEqual(effortOf(applied, "claude-fable-5-2"), "high");
    assert.strictEqual(effortOf(applied, "fable"), "high");
    assert.strictEqual(
      effortOf(applied, "claude-sonnet-5-5"),
      effortOf(rawBundledManifest, "claude-sonnet-5-5"),
    );
  });

  it.effect("applies Opus 5.5 xhigh and Fable high to fetched and disk-cached manifests", () => {
    const remotePayload = {
      ...rawBundledManifest,
      updatedAt: "2099-01-01T00:00:00Z",
    };
    const testLayer = ServerConfig.layerTest(process.cwd(), {
      prefix: "t4-effort-default-manifest-test",
    }).pipe(
      Layer.provideMerge(NodeServices.layer),
      Layer.provideMerge(ServerSettings.layerTest({})),
      Layer.provideMerge(
        Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make((request) =>
            Effect.succeed(HttpClientResponse.fromWeb(request, Response.json(remotePayload))),
          ),
        ),
      ),
    );
    return Effect.gen(function* () {
      const service = yield* makeModelManifest;
      const fetched = yield* service.refresh;
      assert.strictEqual(effortOf(fetched, "claude-opus-5-5"), "xhigh");
      assert.strictEqual(effortOf(fetched, "opus"), "xhigh");
      assert.strictEqual(effortOf(fetched, "claude-fable-5-2"), "high");
      assert.strictEqual(
        effortOf(fetched, "claude-sonnet-5-5"),
        effortOf(rawBundledManifest, "claude-sonnet-5-5"),
      );

      const rebooted = yield* makeModelManifest;
      const cached = yield* rebooted.current;
      assert.strictEqual(effortOf(cached, "claude-opus-5-5"), "xhigh");
      assert.strictEqual(effortOf(cached, "opus"), "xhigh");
      assert.strictEqual(effortOf(cached, "claude-fable-5-2"), "high");
    }).pipe(Effect.scoped, Effect.provide(testLayer));
  });

  it("leaves a manifest without Claude untouched", () => {
    const manifest = { ...BUNDLED_MODEL_MANIFEST, providers: {} };
    assert.strictEqual(applyT4FableEffortDefault(manifest), manifest);
  });
});
