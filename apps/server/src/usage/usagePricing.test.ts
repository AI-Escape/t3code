import { describe, expect, it } from "@effect/vitest";
import type { UsageSpeed } from "@t3tools/provider-core/server/usage";
import {
  cacheSavingsUsd,
  createOverrideRateTable,
  lookupRate,
  parseRateTable,
  priceUsage,
  sameRateTable,
} from "./usagePricing.ts";

const rate = (input: number, cacheRead?: number) => ({
  input_cost_per_token: input,
  output_cost_per_token: input * 5,
  ...(cacheRead === undefined ? {} : { cache_read_input_token_cost: cacheRead }),
});

describe("usage pricing", () => {
  const totals = {
    uncachedInputTokens: 1_000_000,
    cachedInputTokens: 1_000_000,
    cacheCreationTokens: 1_000_000,
    outputTokens: 1_000_000,
    reasoningTokens: 500_000,
  };
  const record = (
    model: string,
    reportedCostUsd: number | null = null,
    speed: UsageSpeed = "standard",
  ) => ({
    model,
    totals,
    reportedCostUsd,
    speed,
  });

  it("uses custom token rates ahead of public and provider-reported costs", () => {
    const table = parseRateTable({ "example-model": rate(1) });
    const overrides = createOverrideRateTable({
      "example-model": {
        inputCostPerMillionTokens: 2,
        outputCostPerMillionTokens: 8,
        cacheReadCostPerMillionTokens: 0.5,
        cacheWriteCostPerMillionTokens: 3,
      },
    });

    for (const reportedCostUsd of [null, 99]) {
      expect(priceUsage(table, record("example-model", reportedCostUsd), overrides)).toMatchObject({
        costUsd: 13.5,
        costSource: "modelPriced",
      });
    }
    expect(cacheSavingsUsd(table, record("example-model"), overrides)).toBe(1.5);
  });

  it("uses a normalized model override unless the displayed variant has its own override", () => {
    const table = parseRateTable({ "example-model": rate(1) });
    const normalized = { ...record("example-model (high)", 99), rateModel: "example-model" };
    const base = {
      inputCostPerMillionTokens: 2,
      outputCostPerMillionTokens: 8,
      cacheReadCostPerMillionTokens: 0.5,
      cacheWriteCostPerMillionTokens: 3,
    };
    const overrides = createOverrideRateTable({ "example-model": base });
    expect(priceUsage(table, normalized, overrides)).toMatchObject({
      costUsd: 13.5,
      costSource: "modelPriced",
    });
    expect(cacheSavingsUsd(table, normalized, overrides)).toBe(1.5);
    const exact = createOverrideRateTable({
      "example-model": base,
      "example-model (high)": { ...base, inputCostPerMillionTokens: 4 },
    });
    expect(priceUsage(table, normalized, exact).costUsd).toBe(15.5);
    expect(cacheSavingsUsd(table, normalized, exact)).toBe(3.5);
  });

  it("falls back to estimates for negative costs but respects a reported zero", () => {
    const table = parseRateTable({ "example-model": rate(1e-6) });
    expect(priceUsage(table, record("example-model", -1))).toEqual(
      priceUsage(table, record("example-model")),
    );
    expect(priceUsage(table, record("unknown-model", -1))).toMatchObject({
      costUsd: 0,
      costSource: "unpriced",
    });
    expect(priceUsage(table, record("example-model", 0))).toMatchObject({
      costUsd: 0,
      costSource: "providerReported",
    });
  });

  it("splits cost by category and prices the speed premium", () => {
    const table = parseRateTable({
      "claude-opus-5-5": {
        ...rate(4e-6, 4e-7),
        cache_creation_input_token_cost: 5e-6,
        provider_specific_entry: { fast: 2 },
      },
    });
    const split = (input: number, cacheRead: number, cacheWrite: number, output: number) => ({
      input: expect.closeTo(input),
      cacheRead: expect.closeTo(cacheRead),
      cacheWrite: expect.closeTo(cacheWrite),
      output: expect.closeTo(output),
    });

    expect(priceUsage(table, record("claude-opus-5-5", null, "fast"))).toEqual({
      costUsd: expect.closeTo(58.8),
      costSource: "modelPriced",
      categoryCostUsd: split(8, 0.8, 10, 40),
      speedPremiumUsd: expect.closeTo(29.4),
    });
    expect(priceUsage(table, record("claude-opus-5-5", 29.4, "fast"))).toEqual({
      costUsd: 29.4,
      costSource: "providerReported",
      categoryCostUsd: split(4, 0.4, 5, 20),
      speedPremiumUsd: expect.closeTo(14.7),
    });
    expect(priceUsage(table, record("unknown-model", 29.4, "fast"))).toMatchObject({
      costUsd: 29.4,
      categoryCostUsd: null,
      speedPremiumUsd: 0,
    });
  });

  it("prices Codex priority and ultrafast requests at their published tier rates", () => {
    const table = parseRateTable({
      "gpt-6-astra": {
        ...rate(1e-5, 1e-6),
        input_cost_per_token_priority: 2e-5,
        output_cost_per_token_priority: 1e-4,
        cache_read_input_token_cost_priority: 2e-6,
        input_cost_per_token_ultrafast: 6e-5,
        output_cost_per_token_ultrafast: 3e-4,
      },
      "gpt-6-sol": rate(2e-6, 2e-7),
    });
    const cost = (model: string, speed: UsageSpeed) =>
      priceUsage(table, record(model, null, speed)).costUsd;
    const standard = cost("gpt-6-astra", "standard");

    expect(cost("gpt-6-astra", "fast")).toBeCloseTo(2 * standard);
    expect(cost("gpt-6-astra", "ultrafast")).toBeCloseTo(6 * standard);
    expect(cacheSavingsUsd(table, record("gpt-6-astra", null, "ultrafast"))).toBeCloseTo(
      6 * cacheSavingsUsd(table, record("gpt-6-astra")),
    );
    expect(cost("gpt-6-sol", "ultrafast")).toBe(cost("gpt-6-sol", "standard"));
  });

  it("prices a request above the model's long-context threshold at its above-tier rates", () => {
    const table = parseRateTable({
      "claude-haiku-5-5": {
        input_cost_per_token: 1e-6,
        output_cost_per_token: 5e-6,
        cache_read_input_token_cost: 1e-7,
        cache_creation_input_token_cost: 1.25e-6,
        input_cost_per_token_above_100k_tokens: 2e-6,
        output_cost_per_token_above_100k_tokens: 7.5e-6,
        cache_read_input_token_cost_above_100k_tokens: 2e-7,
        cache_creation_input_token_cost_above_100k_tokens: 2.5e-6,
      },
      "gpt-6-sol": {
        ...rate(2e-6, 2e-7),
        input_cost_per_token_priority: 4e-6,
        output_cost_per_token_priority: 2e-5,
        cache_read_input_token_cost_priority: 4e-7,
        input_cost_per_token_above_272k_tokens_priority: 8e-6,
        output_cost_per_token_above_272k_tokens_priority: 3e-5,
        cache_read_input_token_cost_above_272k_tokens_priority: 8e-7,
      },
    });
    const longRequest = (
      model: string,
      speed: UsageSpeed,
      totals: { uncached: number; cacheRead: number; cacheWrite: number; output: number },
    ) => ({
      model,
      speed,
      reportedCostUsd: null,
      totals: {
        uncachedInputTokens: totals.uncached,
        cachedInputTokens: totals.cacheRead,
        cacheCreationTokens: totals.cacheWrite,
        outputTokens: totals.output,
        reasoningTokens: 0,
      },
    });

    // The Claude prompt is input + cache read + cache write: 120K, above the 100K tier.
    expect
      .soft(
        priceUsage(
          table,
          longRequest("claude-haiku-5-5", "standard", {
            uncached: 10_000,
            cacheRead: 100_000,
            cacheWrite: 10_000,
            output: 1_000,
          }),
        ).costUsd,
      )
      .toBeCloseTo(10_000 * 2e-6 + 100_000 * 2e-7 + 10_000 * 2.5e-6 + 1_000 * 7.5e-6, 12);
    expect(
      priceUsage(
        table,
        longRequest("gpt-6-sol", "fast", {
          uncached: 20_000,
          cacheRead: 280_000,
          cacheWrite: 0,
          output: 1_000,
        }),
      ).costUsd,
    ).toBeCloseTo(20_000 * 8e-6 + 280_000 * 8e-7 + 1_000 * 3e-5, 12);
  });

  it("treats tables as equal only when every key, alias, speed, cache rate and tier matches", () => {
    const opus = {
      ...rate(5e-6, 5e-7),
      cache_creation_input_token_cost: 6.25e-6,
      cache_creation_input_token_cost_above_1hr: 1e-5,
      input_cost_per_token_priority: 1e-5,
      output_cost_per_token_priority: 5e-5,
      input_cost_per_token_above_200k_tokens: 1e-5,
      output_cost_per_token_above_200k_tokens: 3.75e-5,
      input_cost_per_token_above_200k_tokens_priority: 2e-5,
      output_cost_per_token_above_200k_tokens_priority: 7.5e-5,
    };
    const shared = rate(2e-6, 2e-7);
    const base = {
      "anthropic/claude-opus-5-5": opus,
      "vertex_ai/claude-opus-5-5": opus,
      "vertex_ai/shared-model": shared,
      "bedrock/shared-model": shared,
      "gpt-6-sol": rate(2e-6),
    };
    const {
      input_cost_per_token_above_200k_tokens: _input,
      output_cost_per_token_above_200k_tokens: _output,
      input_cost_per_token_above_200k_tokens_priority: _priorityInput,
      output_cost_per_token_above_200k_tokens_priority: _priorityOutput,
      ...untiered
    } = opus;
    const { "vertex_ai/claude-opus-5-5": _vertex, ...withoutVertex } = base;
    const table = parseRateTable(base);

    expect(
      sameRateTable(table, parseRateTable(Object.fromEntries(Object.entries(base).toReversed()))),
    ).toBe(true);
    for (const changed of [
      withoutVertex,
      { ...base, "bedrock/shared-model": rate(2.5e-6, 2e-7) },
      {
        ...base,
        "anthropic/claude-opus-5-5": { ...opus, cache_creation_input_token_cost_above_1hr: 1.2e-5 },
      },
      { ...base, "gpt-6-sol": { ...rate(2e-6), cache_read_input_token_cost: 2e-7 } },
      { ...base, "anthropic/claude-opus-5-5": { ...opus, output_cost_per_token_priority: 6e-5 } },
      {
        ...base,
        "anthropic/claude-opus-5-5": {
          ...opus,
          input_cost_per_token_ultrafast: 3e-5,
          output_cost_per_token_ultrafast: 1.5e-4,
        },
      },
      {
        ...base,
        "anthropic/claude-opus-5-5": {
          ...opus,
          output_cost_per_token_above_200k_tokens_priority: 8e-5,
        },
      },
      {
        ...base,
        "anthropic/claude-opus-5-5": {
          ...untiered,
          input_cost_per_token_above_272k_tokens: 1e-5,
          output_cost_per_token_above_272k_tokens: 3.75e-5,
        },
      },
    ]) {
      expect(sameRateTable(table, parseRateTable(changed))).toBe(false);
    }
  });

  it("prices a bracketed context-tier variant at the base model's rate", () => {
    const table = parseRateTable({ "claude-fable-5-1": rate(1e-5, 2.5e-7) });

    expect(lookupRate(table, "claude-fable-5-1[1m]")).toEqual(
      lookupRate(table, "claude-fable-5-1"),
    );
    expect(lookupRate(table, "anthropic/Claude-Fable-5-1[1m]")).toBeNull();
  });

  it("adds a bare alias when every qualified entry has the same rate", () => {
    const table = parseRateTable({
      "provider-a/example-model": rate(1),
      "provider-b/example-model": rate(1),
    });

    expect(lookupRate(table, "example-model")).toEqual(
      lookupRate(table, "provider-a/example-model"),
    );
  });

  it("prices a bare name at the model maker's rate when a reseller marks it up", () => {
    const reseller = { "kyma/gemini-4-argon": rate(5.4e-6) };
    const makers = {
      "gemini/gemini-4-argon": rate(2e-6, 1e-7),
      "vertex_ai/gemini-4-argon": rate(2e-6, 1e-7),
    };

    for (const document of [
      { ...reseller, ...makers },
      { ...makers, ...reseller },
    ]) {
      const table = parseRateTable(document);
      expect(lookupRate(table, "gemini-4-argon")).toEqual(
        lookupRate(table, "gemini/gemini-4-argon"),
      );
    }
  });

  it("prices gpt-6.3-astra with built-in fallback rates when absent from LiteLLM, and defers when present", () => {
    const empty = parseRateTable({});
    expect(empty.size).toBe(0);

    // Short context (<= 272k): $8/1M input, $0.40/1M cached read, $10/1M cache write, $40/1M output
    const shortRecord = {
      model: "gpt-6.3-astra",
      reportedCostUsd: null,
      speed: "standard" as UsageSpeed,
      totals: {
        uncachedInputTokens: 100_000,
        cachedInputTokens: 100_000,
        cacheCreationTokens: 50_000,
        outputTokens: 10_000,
        reasoningTokens: 5_000,
      },
    };
    const standard = priceUsage(empty, shortRecord);
    expect(standard.costSource).toBe("modelPriced");
    expect(standard.costUsd).toBeCloseTo(
      100_000 * 8e-6 + 100_000 * 4e-7 + 50_000 * 1e-5 + 10_000 * 4e-5,
      12,
    );
    expect(priceUsage(empty, { ...shortRecord, speed: "fast" }).costUsd).toBeCloseTo(
      2 * standard.costUsd,
      12,
    );
    expect(lookupRate(empty, "openai/gpt-6.3-astra")).not.toBeNull();

    // Long context (> 272k): $16/1M input, $0.80/1M cached read, $20/1M cache write, $60/1M output
    const longRecord = {
      model: "gpt-6.3-astra",
      reportedCostUsd: null,
      speed: "standard" as UsageSpeed,
      totals: {
        uncachedInputTokens: 100_000,
        cachedInputTokens: 200_000,
        cacheCreationTokens: 0,
        outputTokens: 10_000,
        reasoningTokens: 0,
      },
    };
    expect(priceUsage(empty, longRecord).costUsd).toBeCloseTo(
      100_000 * 1.6e-5 + 200_000 * 8e-7 + 10_000 * 6e-5,
      12,
    );

    // Live LiteLLM entry overrides the fallback cleanly.
    const live = parseRateTable({ "gpt-6.3-astra": rate(5e-6, 5e-7) });
    expect(priceUsage(live, shortRecord).costUsd).toBeCloseTo(
      100_000 * 5e-6 + 100_000 * 5e-7 + 50_000 * 5e-6 + 10_000 * 2.5e-5,
      12,
    );
  });

  it("prices claude-opus-5-6 and claude-sonnet-5-6 with built-in fallback rates when absent from LiteLLM, and defers when present", () => {
    const empty = parseRateTable({});
    const usage = (model: string) => ({
      model,
      reportedCostUsd: null,
      speed: "standard" as UsageSpeed,
      cacheCreation1hTokens: 50_000,
      totals: {
        uncachedInputTokens: 100_000,
        cachedInputTokens: 200_000,
        cacheCreationTokens: 150_000,
        outputTokens: 10_000,
        reasoningTokens: 0,
      },
    });

    // Opus 5.6: $4/M input, $0.20/M cache read, $5/M 5m write (100k), $8/M 1h write (50k), $20/M output
    const opus = priceUsage(empty, usage("claude-opus-5-6"));
    expect(opus.costSource).toBe("modelPriced");
    expect(opus.costUsd).toBeCloseTo(
      100_000 * 4e-6 + 200_000 * 2e-7 + 100_000 * 5e-6 + 50_000 * 8e-6 + 10_000 * 2e-5,
      12,
    );
    expect(opus.categoryCostUsd).toEqual({
      input: expect.closeTo(0.4, 12),
      cacheRead: expect.closeTo(0.04, 12),
      cacheWrite: expect.closeTo(0.9, 12),
      output: expect.closeTo(0.2, 12),
    });
    expect(lookupRate(empty, "anthropic/claude-opus-5-6")).toEqual(
      lookupRate(empty, "claude-opus-5-6"),
    );
    expect(lookupRate(empty, "claude-opus-5-6[1m]")).toEqual(lookupRate(empty, "claude-opus-5-6"));
    expect(lookupRate(empty, "anthropic/claude-opus-5-6[1m]")).toEqual(
      lookupRate(empty, "claude-opus-5-6"),
    );

    // Sonnet 5.6: $2/M input, $0.10/M cache read, $2.50/M 5m write (100k), $4/M 1h write (50k), $10/M output
    const sonnet = priceUsage(empty, usage("claude-sonnet-5-6"));
    expect(sonnet.costSource).toBe("modelPriced");
    expect(sonnet.costUsd).toBeCloseTo(
      100_000 * 2e-6 + 200_000 * 1e-7 + 100_000 * 2.5e-6 + 50_000 * 4e-6 + 10_000 * 1e-5,
      12,
    );
    expect(sonnet.categoryCostUsd).toEqual({
      input: expect.closeTo(0.2, 12),
      cacheRead: expect.closeTo(0.02, 12),
      cacheWrite: expect.closeTo(0.45, 12),
      output: expect.closeTo(0.1, 12),
    });
    expect(lookupRate(empty, "anthropic/claude-sonnet-5-6")).toEqual(
      lookupRate(empty, "claude-sonnet-5-6"),
    );
    expect(lookupRate(empty, "claude-sonnet-5-6[1m]")).toEqual(
      lookupRate(empty, "claude-sonnet-5-6"),
    );

    // Live LiteLLM entries override the fallbacks cleanly.
    const live = parseRateTable({
      "anthropic/claude-opus-5-6": rate(6e-6, 6e-7),
      "anthropic/claude-sonnet-5-6": rate(3e-6, 3e-7),
    });
    expect(priceUsage(live, usage("claude-opus-5-6")).costUsd).toBeCloseTo(
      100_000 * 6e-6 + 200_000 * 6e-7 + 150_000 * 6e-6 + 10_000 * 3e-5,
      12,
    );
    expect(priceUsage(live, usage("claude-sonnet-5-6")).costUsd).toBeCloseTo(
      100_000 * 3e-6 + 200_000 * 3e-7 + 150_000 * 3e-6 + 10_000 * 1.5e-5,
      12,
    );
  });
});
