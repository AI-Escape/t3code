import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4Store from "./T4Store.ts";

const harness = () => {
  const meta = new Map<string, string>();
  const delivered: Array<{ threadId: string; text: string }> = [];
  const ran: Array<{ check: string; cwd: string | undefined; since?: string }> = [];
  const settled = new Set<string>();
  // What the next check prints: stdout, or a failing exit.
  const answer = { stdout: "", code: 0, stderr: "" };
  const layer = T4ReplyWatch.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) => Effect.succeed(meta.get(key)),
          setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (input) =>
            Effect.sync(() => {
              delivered.push({ threadId: input.target.id, text: input.text });
              return { delivery: "started", how: "" } as never;
            }),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed({
              id,
              deletedAt: null,
              archivedAt: null,
              settledOverride: null,
              settledAt: settled.has(id) ? "2026-11-23T00:00:00.000Z" : null,
            } as never),
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          run: (input) =>
            Effect.sync(() => {
              ran.push({
                check: String(input.args[1]),
                cwd: input.cwd,
                ...(input.env?.T4_WATCH_SINCE === undefined
                  ? {}
                  : { since: input.env.T4_WATCH_SINCE }),
              });
              return { ...answer, timedOut: false } as never;
            }),
        }),
      ),
    ),
  );
  const use = <A, E>(f: (w: T4ReplyWatch.T4ReplyWatchShape) => Effect.Effect<A, E>) =>
    T4ReplyWatch.T4ReplyWatch.pipe(Effect.flatMap(f), Effect.provide(layer));
  return { meta, delivered, ran, settled, answer, use };
};

const dolma = {
  threadId: "t-triage",
  who: "Dolma",
  about: "USA-3097 early-pay terms",
  check: "usars chat replies USA-3097 --since 2026-11-23T20:09:43Z --from Dolma",
  via: "chat",
  cwd: "/srv/Code/usa-rs",
  deadlineMs: 3_600_000,
  everyMs: 60_000,
};

describe("t4 wait_for_reply", () => {
  it.effect("checks on its interval and posts the reply once, then ends", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-11-23T20:10:00Z"));
      yield* h.use((w) => w.watch(dolma));

      yield* h.use((w) => w.sweep);
      expect(h.ran).toEqual([
        { check: dolma.check, cwd: "/srv/Code/usa-rs", since: "2026-11-23T20:10:00.000Z" },
      ]);
      expect(h.delivered).toEqual([]);

      // Within the minute: no second check.
      yield* TestClock.adjust("30 seconds");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toHaveLength(1);

      h.answer.stdout =
        "2026-11-23 12:49 Dolma: Dexter, Vollrath and Vulcan are all JLA and net 30.\n";
      yield* TestClock.adjust("40 seconds");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toHaveLength(2);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.threadId).toBe("t-triage");
      expect(h.delivered[0]!.text).toContain("REPLY from Dolma (USA-3097 early-pay terms)");
      expect(h.delivered[0]!.text).toContain("all JLA and net 30");
      expect(yield* h.use((w) => w.watches)).toEqual([]);

      yield* TestClock.adjust("5 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toHaveLength(2);
    }),
  );

  it.effect("past its deadline a wait stays open and wakes no one (AI-177)", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-11-23T20:10:00Z"));
      yield* h.use((w) => w.watch({ ...dolma, deadlineMs: 5 * 60_000 }));
      yield* h.use((w) => w.sweep);
      yield* TestClock.adjust("5 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);
      const [open] = yield* h.use((w) => w.watches);
      expect(open?.who).toBe("Dolma");
      expect(open?.id).toMatch(/^w[0-9a-z]+$/);
      expect(T4ReplyWatch.isOverdue(open!, Date.parse("2026-11-23T20:15:00Z"))).toBe(true);
      // Overdue: checked every 5 minutes instead of every minute.
      const ranBefore = h.ran.length;
      yield* TestClock.adjust("2 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.ran.length).toBe(ranBefore);
      yield* TestClock.adjust("4 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.ran.length).toBe(ranBefore + 1);
      // A reply days later still wakes the thread.
      h.answer.stdout = "Dolma: Net 30 is fine";
      yield* TestClock.adjust("3 days");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("REPLY from Dolma");
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect("the user's decision reaches the thread before the wait changes", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-11-23T20:10:00Z"));
      yield* h.use((w) => w.watch({ ...dolma, deadlineMs: 60_000 }));
      yield* h.use((w) => w.watch({ ...dolma, who: "Devon", about: "Leaf rate" }));
      const [d1, d2] = yield* h.use((w) => w.watches);
      const bumped = yield* h.use((w) =>
        w.resolve({ id: d1!.id, action: "bump", note: "ask before lunch" }),
      );
      expect(bumped.delivered).toBe(true);
      expect(h.delivered[0]!.text).toContain(
        "The user wants Dolma (USA-3097 early-pay terms) asked again",
      );
      expect(h.delivered[0]!.text).toContain("ask before lunch");
      const kept = (yield* h.use((w) => w.watches)).find((w) => w.id === d1!.id)!;
      expect(kept.bumps).toBe(1);
      // Due again a day later.
      expect(T4ReplyWatch.isOverdue(kept, Date.parse("2026-11-23T20:11:00Z"))).toBe(false);
      yield* h.use((w) => w.resolve({ id: d2!.id, action: "go_ahead", note: null }));
      expect(h.delivered[1]!.text).toContain("go ahead without Devon (Leaf rate)'s answer");
      expect((yield* h.use((w) => w.watches)).map((w) => w.who)).toEqual(["Dolma"]);
      const missing = yield* h
        .use((w) => w.resolve({ id: "wnope", action: "drop", note: null }))
        .pipe(Effect.flip);
      expect(missing.message).toContain("no open wait");
    }),
  );

  it.effect("a check that keeps failing tells the thread once and keeps trying", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-11-23T20:10:00Z"));
      Object.assign(h.answer, { code: 2, stderr: "usars: unknown command 'chat'" });
      yield* h.use((w) => w.watch(dolma));
      for (let i = 0; i < 7; i++) {
        yield* h.use((w) => w.sweep);
        yield* TestClock.adjust("61 seconds");
      }
      // Five a minute apart, then every 30 minutes.
      expect(h.ran).toHaveLength(5);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("failed 5 times in a row");
      expect(h.delivered[0]!.text).toContain("unknown command 'chat'");
      expect(yield* h.use((w) => w.watches)).toHaveLength(1);
      yield* TestClock.adjust("30 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toHaveLength(6);
      expect(h.delivered).toHaveLength(1);
    }),
  );

  it.effect("replaces a watch on the same person, cancels, and drops a settled thread's", () =>
    Effect.gen(function* () {
      const h = harness();
      const first = yield* h.use((w) => w.watch(dolma));
      expect(first.replaced).toBe(false);
      const again = yield* h.use((w) => w.watch({ ...dolma, who: "dolma", deadlineMs: 7_200_000 }));
      expect(again.replaced).toBe(true);
      expect(yield* h.use((w) => w.watches)).toHaveLength(1);

      yield* h.use((w) => w.watch({ ...dolma, who: "Korin" }));
      const gone = yield* h.use((w) => w.cancel("t-triage", "Korin"));
      expect(gone.map((w) => w.who)).toEqual(["Korin"]);

      h.settled.add("t-triage");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toEqual([]);
      expect(h.delivered).toEqual([]);
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect("follows a conversation: posts each new message and moves T4_WATCH_SINCE past it", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-11-23T20:10:00Z"));
      const chat = {
        ...dolma,
        check: 'usars chat replies USA-3097 --since "$T4_WATCH_SINCE"',
        deadlineMs: 2 * 86_400_000,
        follow: true,
      };
      yield* h.use((w) => w.watch(chat));

      h.answer.stdout = "12:12 Dolma: Vollrath is net 30.\n";
      yield* h.use((w) => w.sweep);
      expect(h.ran.at(-1)!.since).toBe("2026-11-23T20:10:00.000Z");
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("NEW in Dolma (USA-3097 early-pay terms)");
      expect(h.delivered[0]!.text).toContain("Vollrath is net 30");
      expect(h.delivered[0]!.text).toContain("You keep following it until");
      expect((yield* h.use((w) => w.watches))[0]!.posted).toBe(1);

      // Nothing new: no message, and the next check still looks from the last find.
      h.answer.stdout = "";
      yield* TestClock.adjust("61 seconds");
      yield* h.use((w) => w.sweep);
      expect(h.ran.at(-1)!.since).toBe("2026-11-23T20:10:00.000Z");
      expect(h.delivered).toHaveLength(1);

      h.answer.stdout = "12:20 Kinslee: they changed terms this morning.\n";
      yield* TestClock.adjust("61 seconds");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("changed terms");

      h.answer.stdout = "";
      yield* TestClock.adjust("61 seconds");
      yield* h.use((w) => w.sweep);
      expect(h.ran.at(-1)!.since).toBe("2026-11-23T20:12:02.000Z");

      // At its deadline it ends with a note saying how to keep following.
      yield* TestClock.adjust("2 days");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(3);
      expect(h.delivered[2]!.text).toContain("Stopped following Dolma");
      expect(h.delivered[2]!.text).toContain("2 new messages");
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it("reads durations", () => {
    expect(T4ReplyWatch.parseDuration("5m")).toBe(300_000);
    expect(T4ReplyWatch.parseDuration("2h")).toBe(7_200_000);
    expect(T4ReplyWatch.parseDuration("3d")).toBe(259_200_000);
    expect(T4ReplyWatch.parseDuration("30")).toBe(1_800_000);
    expect(T4ReplyWatch.parseDuration("soon")).toBeNull();
    expect(T4ReplyWatch.defaultEvery(3_600_000)).toBe(60_000);
    expect(T4ReplyWatch.defaultEvery(2 * 86_400_000)).toBe(300_000);
  });

  it("extracts email watch thread ids and sender addresses from reply-watch commands (AI-429)", () => {
    expect(
      T4ReplyWatch.parseEmailWatchTarget({
        via: "email",
        check: `email replies --since "$T4_WATCH_SINCE" --thread 'AAkALgAAAAAAHYQDEapmEc2byACqAC-EWg0AmT8B2m2PtEKNwysNDciG0AADfvQxyAAA'`,
      }),
    ).toEqual({
      thread: "AAkALgAAAAAAHYQDEapmEc2byACqAC-EWg0AmT8B2m2PtEKNwysNDciG0AADfvQxyAAA",
      from: [],
    });

    expect(
      T4ReplyWatch.parseEmailWatchTarget({
        via: "email",
        check: `email replies --since "$T4_WATCH_SINCE" --from 'LZvyagintsev@allpointsfps.com, lhenkel@dfsupply.com, lhenkel@dfsupply.com' --thread 'AAMkADgx1234'`,
      }),
    ).toEqual({
      thread: "AAMkADgx1234",
      from: ["lzvyagintsev@allpointsfps.com", "lhenkel@dfsupply.com"],
    });

    expect(
      T4ReplyWatch.parseEmailWatchTarget({
        via: null,
        check: `email replies --since "$T4_WATCH_SINCE" --from='O'\\''Connor@example.com'`,
      }),
    ).toEqual({
      thread: null,
      from: ["o'connor@example.com"],
    });

    expect(
      T4ReplyWatch.parseEmailWatchTarget({
        via: "chat",
        check: `usars chat replies USA-3097 --since "$T4_WATCH_SINCE" --from Dolma`,
      }),
    ).toBeNull();
  });

  it.effect(
    "backs off quietly on transient DNS/network errors during a WAN outage and still delivers the reply after recovery (AI-465)",
    () =>
      Effect.gen(function* () {
        const h = harness();
        yield* TestClock.setTime(Date.parse("2026-12-15T16:40:00Z"));
        yield* h.use((w) =>
          w.watch({
            ...dolma,
            check: `email replies --since "$T4_WATCH_SINCE" --thread 'AAkALg-test'`,
            via: "email",
            deadlineMs: 7 * 86_400_000,
            everyMs: 5 * 60_000,
          }),
        );

        Object.assign(h.answer, {
          code: 1,
          stderr:
            "email: GET https://graph.microsoft.com/v1.0/users/max@aiescape.io/messages/AAkALg-test failed: [Errno -3] Temporary failure in name resolution",
        });

        // 3 consecutive DNS failures at 5m intervals -> backs off to 15m, zero wakes.
        for (let i = 0; i < 3; i++) {
          yield* h.use((w) => w.sweep);
          yield* TestClock.adjust("5 minutes");
        }
        expect(h.ran).toHaveLength(3);
        expect(h.delivered).toEqual([]);

        // 5 minutes after the 3rd failure: backed off to 15m, so no run yet.
        yield* h.use((w) => w.sweep);
        expect(h.ran).toHaveLength(3);

        // 10 more minutes (15m total): runs once more, still silent (< 3h).
        yield* TestClock.adjust("10 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.ran).toHaveLength(4);
        expect(h.delivered).toEqual([]);

        // Internet returns 15m later with the reply -> delivers reply and closes wait.
        Object.assign(h.answer, {
          code: 0,
          stderr: "",
          stdout: "Kelsey: Dashboard updates look good!",
        });
        yield* TestClock.adjust("15 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.ran).toHaveLength(5);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("Dashboard updates look good!");
        expect(yield* h.use((w) => w.watches)).toEqual([]);
      }),
  );

  it.effect(
    "notifies a reply watch once if transient DNS/network errors persist past 3 hours (AI-465)",
    () =>
      Effect.gen(function* () {
        const h = harness();
        yield* TestClock.setTime(Date.parse("2026-12-15T16:40:00Z"));
        yield* h.use((w) =>
          w.watch({
            ...dolma,
            deadlineMs: 7 * 86_400_000,
            everyMs: 5 * 60_000,
          }),
        );

        Object.assign(h.answer, {
          code: 1,
          stderr: "curl: (6) Could not resolve host: broken.invalid",
        });

        // First 3 failures -> 0 notifications.
        yield* h.use((w) => w.sweep);
        yield* TestClock.adjust("5 minutes");
        yield* h.use((w) => w.sweep);
        yield* TestClock.adjust("5 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toEqual([]);

        // 2h40m later (< 3h total): still silent.
        yield* TestClock.adjust("160 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toEqual([]);

        // Past 3h total: notifies once.
        yield* TestClock.adjust("20 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("Could not resolve host");

        // Next sweep does not spam duplicate notification.
        yield* TestClock.adjust("15 minutes");
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toHaveLength(1);
      }),
  );
});
