import { describe, expect, it } from "vite-plus/test";

import { stallDecision } from "./T4Stalls.ts";

const MINUTE = 60_000;
const NOW = 1_000 * MINUTE;
const decide = (
  recordSilentMinutes: number,
  activity?: { readonly receivedMinutesAgo: number; readonly lastFrameType?: string },
) =>
  stallDecision({
    now: NOW,
    recordSilentMinutes,
    silenceMinutes: 15,
    activity:
      activity === undefined
        ? undefined
        : {
            received: NOW - activity.receivedMinutesAgo * MINUTE,
            ...(activity.lastFrameType === undefined
              ? {}
              : { lastFrameType: activity.lastFrameType }),
          },
  });

describe("stallDecision (AI-165)", () => {
  it("leaves a turn whose provider still sends frames", () => {
    // usa-rs USA-3617 run 1: Claude worked on while the record sat 16 minutes behind.
    expect(decide(16, { receivedMinutesAgo: 0.1, lastFrameType: "assistant" })).toBe(
      "provider-active",
    );
  });

  it("closes, as no stall, a finished turn whose end the record missed", () => {
    // Run 2: recording stopped at 1:30 PM PT, Claude ended its turn at 1:36 PM PT.
    expect(decide(22, { receivedMinutesAgo: 16, lastFrameType: "result" })).toBe(
      "finished-unrecorded",
    );
  });

  it("names a record that fell behind a provider now quiet without a result", () => {
    expect(decide(30, { receivedMinutesAgo: 16, lastFrameType: "assistant" })).toBe(
      "record-behind",
    );
  });

  it("is a stall when nothing came from the provider since the record's last update", () => {
    expect(decide(16, { receivedMinutesAgo: 16.5, lastFrameType: "assistant" })).toBe("stalled");
  });

  it("is a stall when the provider's activity is unknown (Codex, or before a restart)", () => {
    expect(decide(16)).toBe("stalled");
  });
});
