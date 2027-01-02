import { assert, describe, it } from "@effect/vitest";
import { ScheduledTaskSchedule } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { nextScheduledRunAt } from "../scheduledTasks/Schedule.ts";
import { nextCronRunAt, parseCron } from "./cron.ts";
import { wakeNoteRefusal, wakePrompt, wakeRefusal } from "./wakes.ts";

const encodeSchedule = Schema.encodeSync(ScheduledTaskSchedule);

const utc = (iso: string) => DateTime.makeUnsafe(iso);
const iso = (value: DateTime.DateTime | null) =>
  value === null ? null : DateTime.formatIso(DateTime.toUtc(value));

describe("t4 cron", () => {
  it("finds the next weekday 09:00", () => {
    // 2026-10-17 is a Saturday.
    assert.equal(
      iso(nextCronRunAt("0 9 * * 1-5", utc("2026-10-17T10:00:00.000Z"))),
      "2026-10-19T09:00:00.000Z",
    );
  });
  it("handles steps, lists and the minute after `from`", () => {
    assert.equal(
      iso(nextCronRunAt("*/15 * * * *", utc("2026-10-17T10:07:30.000Z"))),
      "2026-10-17T10:15:00.000Z",
    );
    assert.equal(
      iso(nextCronRunAt("0 9,17 * * *", utc("2026-10-17T09:00:00.000Z"))),
      "2026-10-17T17:00:00.000Z",
    );
  });
  it("ORs day-of-month and day-of-week when both are restricted", () => {
    // The 1st of the month or any Monday: Mon 2026-10-19 comes before Nov 1.
    assert.equal(
      iso(nextCronRunAt("0 8 1 * 1", utc("2026-10-17T00:00:00.000Z"))),
      "2026-10-19T08:00:00.000Z",
    );
  });
  it("crosses daylight-saving changes in the schedule's zone", () => {
    const pacific = (input: string) =>
      DateTime.makeZonedUnsafe(input, { timeZone: "America/Los_Angeles" });
    // The run before the fall-back (2026-11-01): the next 07:00 is PST.
    assert.equal(
      iso(nextCronRunAt("0 7 * * *", pacific("2026-10-31T14:00:00.789Z"))),
      "2026-11-01T15:00:00.000Z",
    );
    // A job in the repeated hour runs on its first pass only.
    assert.equal(
      iso(nextCronRunAt("30 1 * * *", pacific("2026-11-01T07:00:00.000Z"))),
      "2026-11-01T08:30:00.000Z",
    );
    assert.equal(
      iso(nextCronRunAt("30 1 * * *", pacific("2026-11-01T08:30:00.000Z"))),
      "2026-11-02T09:30:00.000Z",
    );
    // Spring forward (2026-03-08): Monday midnight after a 23-hour Sunday.
    assert.equal(
      iso(nextCronRunAt("0 0 * * 1", pacific("2026-03-07T12:00:00.000Z"))),
      "2026-03-09T07:00:00.000Z",
    );
    assert.equal(
      iso(nextCronRunAt("0 7 * * 1-5", pacific("2026-03-06T15:00:00.000Z"))),
      "2026-03-09T14:00:00.000Z",
    );
  });
  it("rejects malformed expressions", () => {
    assert.isNull(parseCron("0 9 * *"));
    assert.isNull(parseCron("61 * * * *"));
    assert.isNull(nextCronRunAt("x * * * *", utc("2026-10-17T00:00:00.000Z")));
  });
});

describe("t4 once schedule", () => {
  it("runs once in the future and never again", () => {
    const schedule = { type: "once" as const, runAt: "2026-10-17T12:00:00.000Z" };
    assert.equal(
      iso(nextScheduledRunAt(schedule, utc("2026-10-17T10:00:00.000Z"))),
      "2026-10-17T12:00:00.000Z",
    );
    assert.isNull(nextScheduledRunAt(schedule, utc("2026-10-17T12:00:00.000Z")));
  });

  it("decodes a wake stored as {type:'once', at} to upstream's runAt", () => {
    const decode = Schema.decodeUnknownSync(ScheduledTaskSchedule);
    assert.deepEqual(decode({ type: "once", at: "2026-10-17T12:00:00.000Z" }), {
      type: "once",
      runAt: "2026-10-17T12:00:00.000Z",
    });
    assert.deepEqual(decode({ type: "once", runAt: "2026-10-17T12:00:00.000Z" }), {
      type: "once",
      runAt: "2026-10-17T12:00:00.000Z",
    });
    assert.deepEqual(encodeSchedule({ type: "once", runAt: "2026-10-17T12:00:00.000Z" }), {
      type: "once",
      runAt: "2026-10-17T12:00:00.000Z",
    });
  });
});

describe("t4 wake rules", () => {
  const now = Date.parse("2026-10-17T00:00:00.000Z");
  it("caps pending wakes, one-shot distance and recurring frequency", () => {
    assert.isUndefined(wakeRefusal({ type: "once", delayMs: 7_200_000 }, 0, now));
    assert.match(
      wakeRefusal({ type: "once", delayMs: 7_200_000 }, 8, now) ?? "",
      /8 pending wakes/,
    );
    assert.match(wakeRefusal({ type: "once", delayMs: 31 * 86_400_000 }, 0, now) ?? "", /30 days/);
    assert.match(wakeRefusal({ type: "interval", everyMs: 60_000 }, 0, now) ?? "", /5 minutes/);
    assert.isUndefined(wakeRefusal({ type: "cron", expression: "0 9 * * *" }, 0, now));
  });
  it("accepts a note of ordinary length and refuses one used as storage", () => {
    assert.isUndefined(wakeNoteRefusal("x".repeat(2665)));
    assert.isUndefined(wakeNoteRefusal("x".repeat(4000)));
    for (const length of [4001, 10_000]) {
      const refusal = wakeNoteRefusal("x".repeat(length)) ?? "";
      assert.include(refusal, "at most 4000 characters");
      assert.include(refusal, `this one is ${length}`);
    }
  });
  it("writes the WAKE header and the recurring reminder", () => {
    const once = wakePrompt({
      note: "check CI",
      scheduledAtLabel: "2026-10-17 00:00 UTC",
      byTitle: "USA-1 x",
      recurring: false,
    });
    assert.equal(once, 'WAKE (scheduled 2026-10-17 00:00 UTC by "USA-1 x"):\n\ncheck CI');
    assert.include(
      wakePrompt({ note: "n", scheduledAtLabel: "t", byTitle: undefined, recurring: true }),
      "Recurring",
    );
  });
});
