// oxlint-disable effecttsgo/node-builtin-import -- tests write T4_WATCH_EVENTS_FILE and stream config files in temp dirs.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { describe, expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4Store from "./T4Store.ts";

const harness = () => {
  const meta = new Map<string, string>();
  const delivered: Array<{ threadId: string; text: string }> = [];
  const ran: Array<{ check: string; cwd: string | undefined; since?: string }> = [];
  const settled = new Set<string>();
  // What the next check prints: stdout, or a failing exit.
  const answer = { stdout: "", code: 0, stderr: "" };
  // What is broken right now; `stop` is a server stop: whatever is running never finishes.
  const broken: {
    deliver?: "fails" | "stop" | "accepts, then stop";
    threads?: boolean;
    store?: "read" | "save";
  } = {};
  const accepted = new Set<string>();
  const storeDown = Effect.fail(new Error("disk") as never);
  const layer = T4ReplyWatch.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) =>
            Effect.suspend(() =>
              broken.store === "read" ? storeDown : Effect.succeed(meta.get(key)),
            ),
          setMeta: (key: string, value: string) =>
            Effect.suspend(() =>
              broken.store === "save" ? storeDown : Effect.sync(() => void meta.set(key, value)),
            ),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          // As T3 does it: a key it has accepted is not posted again.
          deliver: (input) =>
            Effect.suspend(() => {
              if (broken.deliver === "fails")
                return Effect.fail(new T4Delivery.T4DeliveryError({ message: "box asleep" }));
              if (broken.deliver === "stop") return Effect.never;
              const key = `${input.target.id}:${input.idempotencyKey}`;
              if (input.idempotencyKey === undefined || !accepted.has(key)) {
                accepted.add(key);
                delivered.push({ threadId: input.target.id, text: input.text });
              }
              return broken.deliver === undefined
                ? Effect.succeed({ delivery: "started", how: "" } as never)
                : Effect.never;
            }),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.suspend(() =>
              broken.threads === true
                ? Effect.fail(new Error("database is locked") as never)
                : Effect.succeed({
                    id,
                    deletedAt: null,
                    archivedAt: null,
                    settledOverride: null,
                    settledAt: settled.has(id) ? "2026-11-23T00:00:00.000Z" : null,
                  } as never),
            ),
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
    T4ReplyWatch.T4ReplyWatch.pipe(
      Effect.flatMap((w) =>
        f(w).pipe(Effect.tap(() => (broken.deliver?.includes("stop") ? Effect.yieldNow : w.drain))),
      ),
      Effect.provide(layer),
    );
  return { meta, delivered, ran, settled, answer, broken, use };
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
      expect(missing.notFound).toBe(true);
    }),
  );

  it("computes personGroupKey for single people, emails, variants, and multi-person exclusions (AI-695)", () => {
    expect(T4ReplyWatch.personGroupKey("Dolma")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("  Dolma  ")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Dolma (Operations)")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Korin at Vollrath")).toBe("korin");
    expect(T4ReplyWatch.personGroupKey("Korin from Vollrath")).toBe("korin");
    expect(T4ReplyWatch.personGroupKey("Dolma — Operations")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Dolma - Billing")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Dolma: Operations")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Dolma : Operations")).toBe("dolma");
    expect(T4ReplyWatch.personGroupKey("Dolma (USA-RS) - Ops")).toBe("dolma");
    // Email addresses take precedence and normalize to lowercase.
    expect(T4ReplyWatch.personGroupKey("Korin <Korin@Vollrath.com>")).toBe("korin@vollrath.com");
    expect(T4ReplyWatch.personGroupKey("Dolma (Dolma@ShopUSARS.com)")).toBe("dolma@shopusars.com");
    expect(T4ReplyWatch.personGroupKey("O'Connor@Example.com")).toBe("o'connor@example.com");
    // Hyphenated names and names containing "and"/"or"/"at" substrings stay intact.
    expect(T4ReplyWatch.personGroupKey("Mary-Jane")).toBe("mary-jane");
    expect(T4ReplyWatch.personGroupKey("Jordan")).toBe("jordan");
    expect(T4ReplyWatch.personGroupKey("Andrew")).toBe("andrew");
    expect(T4ReplyWatch.personGroupKey("Matt")).toBe("matt");
    // Multi-person waits and empty/parenthetical-only values return null.
    expect(T4ReplyWatch.personGroupKey("Dolma and Kinslee")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("Dolma or Devon")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("Dolma & Kinslee")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("Dolma/Kinslee")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("Dolma / Kinslee")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("a@b.com, c@d.com")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("   ")).toBeNull();
    expect(T4ReplyWatch.personGroupKey("(team)")).toBeNull();
  });

  it.effect(
    "resolves bundled waits quietly without waking their thread, extends email by 2d and chat by 1d, and removes closed threads (AI-695)",
    () =>
      Effect.gen(function* () {
        const h = harness();
        const t0 = Date.parse("2026-12-23T17:00:00Z");
        yield* TestClock.setTime(t0);
        yield* h.use((w) => w.watch({ ...dolma, deadlineMs: 60_000 }));
        yield* h.use((w) =>
          w.watch({
            ...dolma,
            threadId: "t-email",
            who: "Korin",
            about: "Vollrath quote",
            check: `email replies --since "$T4_WATCH_SINCE" --from 'korin@vollrath.com'`,
            via: "email",
            deadlineMs: 60_000,
          }),
        );
        yield* h.use((w) =>
          w.watch({
            ...dolma,
            threadId: "t-closed",
            who: "Devon",
            about: "Old ask",
            deadlineMs: 60_000,
          }),
        );
        const [chatW, emailW, closedW] = yield* h.use((w) => w.watches);

        // Bundling a live chat wait never calls deliver and advances deadline by +1d.
        const chatRes = yield* h.use((w) =>
          w.resolve({ id: chatW!.id, action: "bundled", note: null }),
        );
        expect(chatRes.delivered).toBe(false);
        expect(chatRes.threadClosed).toBe(false);
        expect(h.delivered).toEqual([]);
        expect(chatRes.watch.bumps).toBe(1);
        expect(chatRes.watch.lastBumpAt).toBe(t0);
        expect(chatRes.watch.bundledAt).toBe(t0);
        expect(chatRes.watch.deadline).toBe(t0 + 86_400_000);
        expect(T4ReplyWatch.isBundled(chatRes.watch, t0)).toBe(true);
        expect(T4ReplyWatch.isBundled(chatRes.watch, t0 + 86_400_000 - 1)).toBe(true);
        expect(T4ReplyWatch.isBundled(chatRes.watch, t0 + 86_400_000)).toBe(false);

        // Bundling a live email wait never calls deliver and advances deadline by +2d.
        const emailRes = yield* h.use((w) =>
          w.resolve({ id: emailW!.id, action: "bundled", note: null }),
        );
        expect(emailRes.delivered).toBe(false);
        expect(emailRes.threadClosed).toBe(false);
        expect(h.delivered).toEqual([]);
        expect(emailRes.watch.bumps).toBe(1);
        expect(emailRes.watch.bundledAt).toBe(t0);
        expect(emailRes.watch.deadline).toBe(t0 + 2 * 86_400_000);
        expect(T4ReplyWatch.isBundled(emailRes.watch, t0 + 36 * 3_600_000)).toBe(true);
        expect(T4ReplyWatch.isBundled(emailRes.watch, t0 + 2 * 86_400_000)).toBe(false);

        // Bundling a wait whose thread is closed removes it cleanly without delivering.
        h.settled.add("t-closed");
        const closedRes = yield* h.use((w) =>
          w.resolve({ id: closedW!.id, action: "bundled", note: null }),
        );
        expect(closedRes.delivered).toBe(false);
        expect(closedRes.threadClosed).toBe(true);
        expect(h.delivered).toEqual([]);
        expect((yield* h.use((w) => w.watches)).map((w) => w.id)).toEqual([chatW!.id, emailW!.id]);

        // Later individual bump after expiry clears bundledAt so isBundled stays false.
        yield* TestClock.adjust("2 days");
        const bumpedAfter = yield* h.use((w) =>
          w.resolve({ id: chatW!.id, action: "bump", note: "follow up directly" }),
        );
        expect(bumpedAfter.delivered).toBe(true);
        expect(bumpedAfter.threadClosed).toBe(false);
        expect(bumpedAfter.watch.bundledAt).toBeUndefined();
        expect(T4ReplyWatch.isBundled(bumpedAfter.watch, t0 + 2 * 86_400_000)).toBe(false);
      }),
  );

  it.effect(
    "formats info resolve messages distinctly for source='reply' vs source='user' without claiming user authority (AI-695)",
    () =>
      Effect.gen(function* () {
        const h = harness();
        yield* TestClock.setTime(Date.parse("2026-12-23T17:00:00Z"));
        yield* h.use((w) => w.watch(dolma));
        yield* h.use((w) => w.watch({ ...dolma, who: "Devon", about: "freight cost" }));
        yield* h.use((w) => w.watch({ ...dolma, who: "Korin", about: "lead time" }));
        const [wReply, wReplyEmpty, wUser] = yield* h.use((w) => w.watches);

        const r1 = yield* h.use((w) =>
          w.resolve({
            id: wReply!.id,
            action: "info",
            note: "Approved, ship today.",
            source: "reply",
          }),
        );
        expect(r1.delivered).toBe(true);
        expect(r1.threadClosed).toBe(false);
        expect(h.delivered[0]!.text).toBe(
          "REPLY from Dolma (USA-3097 early-pay terms) (routed from a combined reply): Approved, ship today. Your wait has ended - act on it. If you still need another answer, call wait_for_reply again.",
        );
        expect(h.delivered[0]!.text).not.toContain("from the user");

        yield* h.use((w) =>
          w.resolve({
            id: wReplyEmpty!.id,
            action: "info",
            note: null,
            source: "reply",
          }),
        );
        expect(h.delivered[1]!.text).toContain(
          "(routed from a combined reply): (no details given)",
        );
        expect(h.delivered[1]!.text).not.toContain("from the user");

        yield* h.use((w) =>
          w.resolve({
            id: wUser!.id,
            action: "info",
            note: "Max checked — use 2 weeks.",
          }),
        );
        expect(h.delivered[2]!.text).toContain("from the user:");
        expect(h.delivered[2]!.text).toContain("Max checked — use 2 weeks.");
        expect(h.delivered[2]!.text).not.toContain("routed from a combined reply");
      }),
  );

  it.effect(
    "distinguishes delivery failure (notFound undefined) from missing wait (notFound true) (AI-695)",
    () =>
      Effect.gen(function* () {
        const meta = new Map<string, string>();
        const layer = T4ReplyWatch.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(T4Store.T4Store)({
                meta: (key: string) => Effect.succeed(meta.get(key)),
                setMeta: (key: string, value: string) =>
                  Effect.sync(() => void meta.set(key, value)),
              }),
              Layer.mock(T4Delivery.T4Delivery)({
                deliver: () => Effect.fail({ message: "thread busy" } as never),
              }),
              Layer.mock(ThreadManagementService.ThreadManagementService)({
                getThreadShell: (id) =>
                  Effect.succeed({
                    id,
                    deletedAt: null,
                    archivedAt: null,
                    settledOverride: null,
                    settledAt: null,
                  } as never),
              }),
              Layer.mock(ProcessRunner.ProcessRunner)({}),
            ),
          ),
        );
        const use = <A, E>(f: (w: T4ReplyWatch.T4ReplyWatchShape) => Effect.Effect<A, E>) =>
          T4ReplyWatch.T4ReplyWatch.pipe(Effect.flatMap(f), Effect.provide(layer));

        const { watch: created } = yield* use((w) => w.watch(dolma));
        const deliveryErr = yield* use((w) =>
          w.resolve({ id: created.id!, action: "info", note: "answer" }),
        ).pipe(Effect.flip);
        expect(deliveryErr.message).toContain("couldn't reach");
        expect(deliveryErr.notFound).toBeUndefined();
        // Wait stays intact on failed delivery.
        expect(yield* use((w) => w.watches)).toHaveLength(1);
      }),
  );

  it.effect.each([
    { name: "the delivery fails", broken: { deliver: "fails" } },
    { name: "the server stops before T3 has the message", broken: { deliver: "stop" } },
    { name: "the server stops right after T3 took it", broken: { deliver: "accepts, then stop" } },
    { name: "the thread can't be read", broken: { threads: true } },
  ] as const)("an answer arrives exactly once when $name (AI-837)", ({ broken }) =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-12-31T20:00:00Z"));
      yield* h.use((w) => w.watch({ ...dolma, deadlineMs: 60_000 }));
      h.answer.stdout = "Kinslee: yes, sent it this morning";
      Object.assign(h.broken, broken);
      yield* h.use((w) => w.sweep);

      // Found, so nobody is asked again; not delivered, so it is still there.
      const [kept] = yield* h.use((w) => w.watches);
      expect(kept?.pending?.text).toContain("sent it this morning");
      expect(T4ReplyWatch.isOverdue(kept!, Date.parse("2027-01-02T00:00:00Z"))).toBe(false);

      h.answer.stdout = "";
      delete h.broken.deliver;
      delete h.broken.threads;
      yield* TestClock.adjust("30 seconds");
      yield* h.use((w) => w.sweep);
      yield* TestClock.adjust("10 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.ran).toHaveLength(1);
      expect(h.delivered.map((d) => d.text)).toEqual([expect.stringContaining("REPLY from Dolma")]);
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect(
    "an answer that can't be saved or a list that can't be read loses no wait (AI-837)",
    () =>
      Effect.gen(function* () {
        const h = harness();
        yield* TestClock.setTime(Date.parse("2026-12-31T20:00:00Z"));
        yield* h.use((w) => w.watch(dolma));
        h.answer.stdout = "Kinslee: yes";
        h.broken.store = "save";
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toEqual([]);

        h.broken.store = "read";
        yield* h.use((w) => w.sweep);
        const refused = yield* h.use((w) => w.watch({ ...dolma, who: "Korin" })).pipe(Effect.flip);
        expect(refused.message).toContain("could not be read");

        delete h.broken.store;
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toHaveLength(1);
        expect(yield* h.use((w) => w.watches)).toEqual([]);
      }),
  );

  it.effect("keeps trying a thread it can't reach, slower each time, and says so (AI-837)", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-12-31T20:00:00Z"));
      yield* h.use((w) => w.watch(dolma));
      h.answer.stdout = "Kinslee: yes";
      h.broken.deliver = "fails";
      const tries: Array<number> = [];
      for (let i = 0; i < 8; i++) {
        yield* h.use((w) => w.sweep);
        tries.push((yield* h.use((w) => w.watches))[0]!.pending!.tries);
        yield* TestClock.adjust("30 seconds");
      }
      expect(tries).toEqual([1, 2, 2, 3, 3, 3, 4, 4]);
      const [stuck] = yield* h.use((w) => w.watches);
      expect(T4ReplyWatch.problemOf(stuck!)).toContain("could not be delivered yet (tried 4 times");
      expect(T4ReplyWatch.problemOf(stuck!)).toContain("box asleep");
    }),
  );

  it.effect("a found answer outlives cancelling or replacing its wait (AI-837)", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* TestClock.setTime(Date.parse("2026-12-31T20:00:00Z"));
      yield* h.use((w) => w.watch({ ...dolma, follow: true }));
      h.answer.stdout = "Dolma: the first answer";
      h.broken.deliver = "fails";
      yield* h.use((w) => w.sweep);
      h.answer.stdout = "";
      expect((yield* h.use((w) => w.watch(dolma))).replaced).toBe(true);
      expect(yield* h.use((w) => w.cancel("t-triage", null))).toHaveLength(2);
      expect(yield* h.use((w) => w.watches)).toHaveLength(1);

      delete h.broken.deliver;
      yield* TestClock.adjust("1 minute");
      yield* h.use((w) => w.sweep);
      expect(h.delivered.map((d) => d.text)).toEqual([expect.stringContaining("the first answer")]);
      expect(yield* h.use((w) => w.watches)).toEqual([]);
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

interface FakeStreamProc {
  readonly command: string;
  readonly kills: Array<NodeJS.Signals>;
  readonly emitStdout: (chunk: string) => void;
  readonly emitExit: (code: number | null, signal?: NodeJS.Signals | null) => void;
}

interface StreamHarnessOptions {
  /** True while the list of waits can't be read. */
  readonly listDown?: () => boolean;
  readonly meta?: Map<string, string>;
  readonly fallbackAfterSeconds?: number;
  readonly heartbeatTimeoutSeconds?: number;
  readonly onRun?: (input: {
    readonly check: string;
    readonly since: string | undefined;
    readonly trigger: string | undefined;
    readonly eventsFile: string | undefined;
  }) => Effect.Effect<{ readonly stdout: string; readonly code: number; readonly stderr: string }>;
}

const makeStreamHarness = Effect.fn("test.makeStreamHarness")(function* (
  options?: StreamHarnessOptions,
) {
  const dir = yield* Effect.acquireRelease(
    Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-reply-watch-stream-"))),
    (d) =>
      Effect.sync(() => {
        NodeFS.rmSync(d, { recursive: true, force: true });
      }),
  );
  const cfgFile = NodePath.join(dir, "reply-streams.json");
  NodeFS.writeFileSync(
    cfgFile,
    JSON.stringify({
      streams: [
        {
          name: "usars-events",
          clients: ["usa-rs"],
          command: "usars events",
          fallbackAfterSeconds: options?.fallbackAfterSeconds ?? 120,
          heartbeatTimeoutSeconds: options?.heartbeatTimeoutSeconds ?? 180,
        },
      ],
    }),
    "utf8",
  );

  const meta = options?.meta ?? new Map<string, string>();
  const metaWrites: Array<{ readonly key: string; readonly value: string }> = [];
  const delivered: Array<{ readonly threadId: string; readonly text: string }> = [];
  const ran: Array<{
    readonly check: string;
    readonly since: string | undefined;
    readonly trigger: string | undefined;
    readonly eventsFile: string | undefined;
  }> = [];
  const spawned: Array<FakeStreamProc> = [];
  let nextPid = 52_000;

  const spawner: T4ReplyStreams.StreamSpawner = {
    spawn: (command) => {
      const pid = nextPid++;
      const kills: Array<NodeJS.Signals> = [];
      const stdoutListeners: Array<(chunk: string) => void> = [];
      const exitListeners: Array<(code: number | null, signal: NodeJS.Signals | null) => void> = [];
      let exited = false;
      const emitExit = (code: number | null, signal: NodeJS.Signals | null = null) => {
        if (exited) return;
        exited = true;
        for (const fn of exitListeners) fn(code, signal);
      };
      const proc: FakeStreamProc = {
        command,
        kills,
        emitStdout: (chunk) => {
          for (const fn of stdoutListeners) fn(chunk);
        },
        emitExit,
      };
      spawned.push(proc);
      return {
        pid,
        onStdout: (fn) => stdoutListeners.push(fn),
        onStderr: () => {},
        onExit: (fn) => exitListeners.push(fn),
        onError: () => {},
        kill: (sig) => {
          kills.push(sig);
          emitExit(null, sig);
        },
      };
    },
  };

  const defaultAnswer = { stdout: "", code: 0, stderr: "" };
  const storeLayer = Layer.mock(T4Store.T4Store)({
    meta: (key: string) =>
      Effect.suspend(() =>
        key === "reply-watches" && options?.listDown?.() === true
          ? Effect.fail(new Error("disk") as never)
          : Effect.succeed(meta.get(key)),
      ),
    setMeta: (key: string, value: string) =>
      Effect.sync(() => {
        meta.set(key, value);
        metaWrites.push({ key, value });
      }),
  });
  const streamsLayer = T4ReplyStreams.layerWithOptions({
    configPaths: [cfgFile],
    env: { T4_CLIENT: "usa-rs" },
    spawner,
    secretsDir: dir,
  }).pipe(Layer.provide(storeLayer));

  const fullLayer = Layer.merge(T4ReplyWatch.layer, streamsLayer).pipe(
    Layer.provide(streamsLayer),
    Layer.provide(
      Layer.mergeAll(
        storeLayer,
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
              settledAt: null,
            } as never),
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          run: (input) =>
            Effect.gen(function* () {
              const call = {
                check: String(input.args[1]),
                since: input.env?.T4_WATCH_SINCE,
                trigger: input.env?.T4_WATCH_TRIGGER,
                eventsFile: input.env?.T4_WATCH_EVENTS_FILE,
              };
              ran.push(call);
              const out = options?.onRun ? yield* options.onRun(call) : { ...defaultAnswer };
              return { ...out, timedOut: false } as never;
            }),
        }),
      ),
    ),
  );

  const scope = yield* Scope.make();
  const ctx = yield* Layer.buildWithScope(fullLayer, scope);
  const watch = Context.get(ctx, T4ReplyWatch.T4ReplyWatch);
  const streams = Context.get(ctx, T4ReplyStreams.T4ReplyStreams);

  return {
    meta,
    metaWrites,
    delivered,
    ran,
    spawned,
    defaultAnswer,
    watch,
    streams,
    close: Scope.close(scope, Exit.void),
  };
});

describe("t4 wait_for_reply event-stream mode (AI-655)", () => {
  it.effect(
    "parses T4_WATCH_EVENTS_FILE (array, hybrid poll object, empty, malformed), cleans up temp file, and suppresses timers only when poll is false",
    () =>
      Effect.gen(function* () {
        let payloadByCheck: Record<string, string | null> = {
          "check-events": JSON.stringify([
            { kind: "chat", key: "USA-3097" },
            { kind: " chat ", key: " USA-3097 " },
            { kind: "", key: "ignored" },
          ]),
          "check-hybrid": JSON.stringify({
            events: [{ kind: "chat", key: "USA-4000" }],
            poll: true,
          }),
          "check-malformed": "{not valid json",
        };
        const tempFiles: Array<string> = [];
        const h = yield* makeStreamHarness({
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.sync(() => {
              const body = payloadByCheck[call.check];
              if (body !== undefined && body !== null && call.eventsFile) {
                NodeFS.writeFileSync(call.eventsFile, body, "utf8");
                tempFiles.push(call.eventsFile);
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* h.watch.watch({ ...dolma, who: "Dolma", check: "check-events" });
        yield* h.watch.watch({ ...dolma, who: "Devon", check: "check-hybrid" });
        yield* h.watch.watch({ ...dolma, who: "Korin", check: "check-malformed" });

        // First sweep runs all three checks and lazily starts the stream.
        yield* h.watch.sweep;
        expect(h.ran).toHaveLength(3);
        expect(h.spawned).toHaveLength(1);
        // Every temp events file was deleted in Effect.ensuring.
        for (const f of tempFiles) expect(NodeFS.existsSync(f)).toBe(false);

        const watches = yield* h.watch.watches;
        const dolmaW = watches.find((w) => w.who === "Dolma")!;
        const devonW = watches.find((w) => w.who === "Devon")!;
        const korinW = watches.find((w) => w.who === "Korin")!;
        expect(dolmaW.events).toEqual([{ kind: "chat", key: "USA-3097" }]);
        expect(dolmaW.eventsPoll).toBe(false);
        expect(devonW.events).toEqual([{ kind: "chat", key: "USA-4000" }]);
        expect(devonW.eventsPoll).toBe(true);
        expect(korinW.events).toBeUndefined();

        // Mark stream connected (with non-zero id so no cold_ready catch-up runs).
        h.spawned[0]!.emitStdout('{"id":100,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;
        const ranAfterReady = h.ran.length;

        // 2 minutes later: event-only Dolma is NOT timer-polled, while hybrid Devon and malformed Korin ARE polled.
        yield* TestClock.adjust("2 minutes");
        yield* h.watch.sweep;
        const polledChecks = h.ran.slice(ranAfterReady).map((r) => r.check);
        expect(polledChecks).toEqual(["check-hybrid", "check-malformed"]);

        // Clearing events with [] returns watch to normal timer polling.
        payloadByCheck = { ...payloadByCheck, "check-hybrid": JSON.stringify({ events: [] }) };
        yield* TestClock.adjust("2 minutes");
        yield* h.watch.sweep;
        const updatedDevon = (yield* h.watch.watches).find((w) => w.who === "Devon")!;
        expect(updatedDevon.events).toBeUndefined();
      }),
  );

  it.effect(
    "wakes only matching watches on stream event, coalesces bursts, passes T4_WATCH_TRIGGER=event, and delivers reply",
    () =>
      Effect.gen(function* () {
        let replyOnMatch = "";
        let listDown = false;
        const h = yield* makeStreamHarness({
          listDown: () => listDown,
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.sync(() => {
              if (call.eventsFile) {
                const key = call.check === "check-a" ? "USA-1" : "USA-2";
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key }]),
                  "utf8",
                );
              }
              const mine = call.check === "check-a" || replyOnMatch.startsWith("Bob");
              return { stdout: mine ? replyOnMatch : "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* h.watch.watch({ ...dolma, who: "Alice", check: "check-a" });
        yield* h.watch.watch({ ...dolma, who: "Bob", check: "check-b" });
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":10,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;
        const beforeEvent = h.ran.length;

        // Burst of 3 matching events for USA-1 within 500ms coalesces into 1 check on check-a only.
        replyOnMatch = "Alice: confirmed net 30.";
        h.spawned[0]!.emitStdout('{"id":11,"kind":"chat","key":"USA-1"}\n');
        h.spawned[0]!.emitStdout('{"id":12,"kind":"chat","key":"USA-1"}\n');
        h.spawned[0]!.emitStdout('{"id":13,"kind":"chat","key":"USA-1"}\n');
        yield* h.streams.drain;

        // Before 500ms coalesce window elapses: nothing ran yet.
        yield* TestClock.adjust("200 millis");
        expect(h.ran).toHaveLength(beforeEvent);

        yield* TestClock.adjust("300 millis");
        yield* h.watch.drain;
        expect(h.ran.slice(beforeEvent)).toEqual([
          expect.objectContaining({ check: "check-a", trigger: "event" }),
        ]);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("confirmed net 30");
        expect((yield* h.watch.watches).map((w) => w.who)).toEqual(["Bob"]);

        // An event that comes while the list can't be read is caught up by the next sweep (AI-837).
        replyOnMatch = "Bob: shipped";
        listDown = true;
        h.spawned[0]!.emitStdout('{"id":14,"kind":"chat","key":"USA-2"}\n');
        yield* h.streams.drain;
        listDown = false;
        yield* h.watch.sweep;
        yield* h.watch.drain;
        expect(h.delivered[1]!.text).toContain("Bob: shipped");
      }),
  );

  it.effect(
    "detects a mid-check event race even on the very first check before events are persisted and triggers one immediate follow-up",
    () =>
      Effect.gen(function* () {
        const firstCheckEntered = yield* Deferred.make<void>();
        const releaseFirstCheck = yield* Deferred.make<void>();
        let newWatchCalls = 0;

        const h = yield* makeStreamHarness({
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.gen(function* () {
              if (call.check === "check-existing") {
                if (call.eventsFile) {
                  NodeFS.writeFileSync(
                    call.eventsFile,
                    JSON.stringify([{ kind: "chat", key: "USA-OLD" }]),
                    "utf8",
                  );
                }
                return { stdout: "", code: 0, stderr: "" };
              }
              newWatchCalls += 1;
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: "USA-NEW" }]),
                  "utf8",
                );
              }
              if (newWatchCalls === 1) {
                yield* Deferred.succeed(firstCheckEntered, undefined);
                yield* Deferred.await(releaseFirstCheck);
                return { stdout: "", code: 0, stderr: "" };
              }
              return { stdout: "New reply arrived mid-first-check!", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        // Prime stream with an already-subscribed watch so the stream is running before the new watch's first check.
        yield* h.watch.watch({ ...dolma, who: "Existing", check: "check-existing" });
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":50,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;

        // Add the new watch and start its very first check (before events are saved on it).
        yield* h.watch.watch({ ...dolma, who: "Newcomer", check: "check-new" });
        const sweepFiber = yield* Effect.forkChild(h.watch.sweep);
        yield* Deferred.await(firstCheckEntered);

        // Matching event arrives WHILE the first check is in flight!
        h.spawned[0]!.emitStdout('{"id":51,"kind":"chat","key":"USA-NEW"}\n');
        yield* h.streams.drain;

        // Release first check (returns empty, writes events=[USA-NEW]) -> immediate follow-up runs and delivers reply!
        yield* Deferred.succeed(releaseFirstCheck, undefined);
        yield* Fiber.join(sweepFiber);
        yield* h.watch.drain;

        expect(newWatchCalls).toBe(2);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("New reply arrived mid-first-check!");
      }),
  );

  it.effect(
    "persists pendingEventCheck BEFORE lastEventId so restarting T3 mid-check does not lose the reply even with --after",
    () =>
      Effect.gen(function* () {
        const sharedMeta = new Map<string, string>();
        let replyText = "";

        const h1 = yield* makeStreamHarness({
          meta: sharedMeta,
          onRun: (call) =>
            Effect.sync(() => {
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: "USA-8123" }]),
                  "utf8",
                );
              }
              return { stdout: replyText, code: 0, stderr: "" };
            }),
        });

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* h1.watch.watch({ ...dolma, check: "check-restart" });
        yield* h1.watch.sweep;
        h1.spawned[0]!.emitStdout('{"id":8000,"kind":"ready"}\n');
        yield* h1.streams.drain;
        yield* h1.watch.drain;
        h1.metaWrites.length = 0;

        // Matching event 8123 arrives: verify reply-watches (pendingEventCheck) is written BEFORE reply-event-stream-state (8123).
        h1.spawned[0]!.emitStdout('{"id":8123,"kind":"chat","key":"USA-8123"}\n');
        yield* h1.streams.drain;

        const watchWriteIdx = h1.metaWrites.findIndex(
          (w) => w.key === "reply-watches" && w.value.includes('"pendingEventCheck":true'),
        );
        const cursorWriteIdx = h1.metaWrites.findIndex(
          (w) => w.key === "reply-event-stream-state" && w.value.includes('"8123"'),
        );
        expect(watchWriteIdx).toBeGreaterThanOrEqual(0);
        expect(cursorWriteIdx).toBeGreaterThan(watchWriteIdx);

        // Simulate T3 restart BEFORE the 500ms coalesced check fires!
        yield* h1.close;

        // Boot fresh T4ReplyWatch + T4ReplyStreams against the same t4_meta store.
        replyText = "Dolma: reply that survived restart!";
        const h2 = yield* makeStreamHarness({
          meta: sharedMeta,
          onRun: (call) =>
            Effect.sync(() => {
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: "USA-8123" }]),
                  "utf8",
                );
              }
              return { stdout: replyText, code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h2.close);

        yield* h2.watch.sweep;
        // Stream resumed with --after 8123 AND the persisted pendingEventCheck ran immediately with trigger="startup"!
        expect(h2.spawned[0]!.command).toBe("exec usars events --after 8123");
        expect(h2.ran).toEqual([
          expect.objectContaining({ check: "check-restart", trigger: "startup" }),
        ]);
        yield* h2.watch.drain;
        expect(h2.delivered).toHaveLength(1);
        expect(h2.delivered[0]!.text).toContain("reply that survived restart!");
      }),
  );

  it.effect(
    "paces catch-up checks across subscribed watches on stream reset with max concurrency 3",
    () =>
      Effect.gen(function* () {
        let activeNow = 0;
        let maxConcurrent = 0;
        const gateQueue = yield* Queue.unbounded<Deferred.Deferred<void>>();
        let resetPhase = false;

        const h = yield* makeStreamHarness({
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.gen(function* () {
              if (call.eventsFile && call.check !== "check-email") {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: call.check }]),
                  "utf8",
                );
              }
              if (resetPhase && call.trigger === "reset") {
                activeNow += 1;
                maxConcurrent = Math.max(maxConcurrent, activeNow);
                const gate = yield* Deferred.make<void>();
                yield* Queue.offer(gateQueue, gate);
                yield* Deferred.await(gate);
                activeNow -= 1;
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        for (let i = 1; i <= 6; i++) {
          yield* h.watch.watch({
            ...dolma,
            threadId: `t-${i}`,
            who: `Person${i}`,
            check: `check-${i}`,
          });
        }
        // Plus one non-event email watch that should NOT be triggered by reset.
        yield* h.watch.watch({
          ...dolma,
          threadId: "t-email",
          who: "Vendor",
          check: "check-email",
        });

        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":9000,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;
        const beforeReset = h.ran.length;

        // Emit reset with id 9500 -> marks all 6 subscribed watches, paces at concurrency <= 3.
        resetPhase = true;
        h.spawned[0]!.emitStdout('{"id":9500,"kind":"reset"}\n');
        yield* h.streams.drain;

        // Take wave 1 (3 concurrent checks) and verify semaphore caps concurrency at 3.
        const wave1 = [
          yield* Queue.take(gateQueue),
          yield* Queue.take(gateQueue),
          yield* Queue.take(gateQueue),
        ];
        expect(activeNow).toBe(3);
        expect(maxConcurrent).toBe(3);

        // A 30s sweep() ticking mid-drain MUST NOT steal the 3 queued reset watches or breach concurrency 3.
        yield* h.watch.sweep;
        expect(activeNow).toBe(3);
        expect(maxConcurrent).toBe(3);
        expect(h.ran.slice(beforeReset).some((r) => r.trigger === "startup")).toBe(false);

        for (const g of wave1) yield* Deferred.succeed(g, undefined);

        // Take wave 2 (remaining 3 checks) and release them.
        const wave2 = [
          yield* Queue.take(gateQueue),
          yield* Queue.take(gateQueue),
          yield* Queue.take(gateQueue),
        ];
        expect(maxConcurrent).toBe(3);
        for (const g of wave2) yield* Deferred.succeed(g, undefined);
        yield* h.watch.drain;

        const resetRuns = h.ran.slice(beforeReset);
        expect(resetRuns).toHaveLength(6);
        expect(resetRuns.every((r) => r.trigger === "reset")).toBe(true);
        expect(resetRuns.some((r) => r.check === "check-email")).toBe(false);
        expect(maxConcurrent).toBe(3);
      }),
  );

  it.effect(
    "honors 120s disconnect grace window, staggers fallback polling across [0, 60s], and stops polling on reconnect",
    () =>
      Effect.gen(function* () {
        const h = yield* makeStreamHarness({
          fallbackAfterSeconds: 120,
          onRun: (call) =>
            Effect.sync(() => {
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: call.check }]),
                  "utf8",
                );
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        // Create several watches so deterministic offsets span both early (<30s) and late (>30s) halves.
        for (let i = 0; i < 8; i++) {
          yield* h.watch.watch({
            ...dolma,
            threadId: `t-stagger-${i}`,
            who: `Staff${i}`,
            check: `check-stagger-${i}`,
            everyMs: 60_000,
          });
        }
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":10,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;

        const watches = yield* h.watch.watches;
        const early = watches.filter((w) => T4ReplyWatch.fallbackOffsetMs(w.id) <= 30_000);
        const late = watches.filter((w) => T4ReplyWatch.fallbackOffsetMs(w.id) > 30_000);
        expect(early.length).toBeGreaterThan(0);
        expect(late.length).toBeGreaterThan(0);

        // Advance 2 minutes while connected so all watches have now - lastCheck >= everyMs.
        yield* TestClock.adjust("2 minutes");
        const beforeDisconnect = h.ran.length;

        // Disconnect stream (explicit status false so it stays disconnected across the test).
        h.spawned[0]!.emitStdout('{"type":"status","connected":false}\n');
        yield* h.streams.drain;

        // 119s disconnected (< 120s grace): STILL no timer polling. Keep process heartbeating so heartbeat watchdog does not respawn it.
        yield* TestClock.adjust("119 seconds");
        h.spawned[0]!.emitStdout('{"kind":"heartbeat"}\n');
        yield* h.streams.drain;
        yield* h.watch.sweep;
        expect(h.ran).toHaveLength(beforeDisconnect);

        // Cross 120s + 30s into fallback window -> only watches with offset <= 30s run!
        yield* TestClock.adjust("31 seconds");
        yield* h.watch.sweep;
        const wave1 = h.ran.slice(beforeDisconnect).map((r) => r.check);
        expect(wave1.sort()).toEqual(early.map((w) => w.check).sort());

        // Cross 120s + 60s -> remaining late watches run!
        const afterWave1 = h.ran.length;
        yield* TestClock.adjust("30 seconds");
        yield* h.watch.sweep;
        const wave2 = h.ran.slice(afterWave1).map((r) => r.check);
        expect(wave2.sort()).toEqual(late.map((w) => w.check).sort());

        // Reconnect stream -> timer polling stops again (2m > 60s everyMs, < 180s heartbeat timeout)!
        h.spawned[0]!.emitStdout('{"type":"status","connected":true}\n');
        yield* h.streams.drain;
        const afterReconnect = h.ran.length;
        yield* TestClock.adjust("2 minutes");
        yield* h.watch.sweep;
        expect(h.ran).toHaveLength(afterReconnect);
      }),
  );

  it.effect(
    "preserves events on check failure, runs one final deadline check (cleared by bump), and closes follow watches at deadline",
    () =>
      Effect.gen(function* () {
        let failOnce = false;
        let followReplyAtDeadline = "";
        const h = yield* makeStreamHarness({
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.sync(() => {
              if (call.check === "check-wait" && failOnce) {
                return { stdout: "", code: 1, stderr: "temporary boom" };
              }
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: call.check }]),
                  "utf8",
                );
              }
              if (call.check === "check-follow" && call.trigger === "deadline") {
                return { stdout: followReplyAtDeadline, code: 0, stderr: "" };
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* h.watch.watch({
          ...dolma,
          who: "Dolma",
          check: "check-wait",
          deadlineMs: 5 * 60_000,
          everyMs: 60_000,
        });
        yield* h.watch.watch({
          ...dolma,
          who: "Kinslee",
          check: "check-follow",
          deadlineMs: 5 * 60_000,
          everyMs: 60_000,
          follow: true,
        });
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":1,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;

        // Trigger a failing event check on Dolma -> prior events preserved, retries on normal backoff.
        failOnce = true;
        h.spawned[0]!.emitStdout('{"id":2,"kind":"chat","key":"check-wait"}\n');
        yield* h.streams.drain;
        yield* TestClock.adjust("500 millis");
        yield* h.watch.drain;
        const failedDolma = (yield* h.watch.watches).find((w) => w.who === "Dolma")!;
        expect(failedDolma.failures).toBe(1);
        expect(failedDolma.events).toEqual([{ kind: "chat", key: "check-wait" }]);

        // Recover on next 60s retry -> failures reset to 0 and event-driven mode resumes.
        failOnce = false;
        yield* TestClock.adjust("61 seconds");
        yield* h.watch.sweep;
        expect((yield* h.watch.watches).find((w) => w.who === "Dolma")!.failures).toBe(0);

        // Advance to deadline (5m total): both Dolma and follow Kinslee run ONE final check with trigger="deadline".
        followReplyAtDeadline = "Kinslee: last message before deadline.";
        const beforeDeadline = h.ran.length;
        yield* TestClock.adjust("4 minutes");
        yield* h.watch.sweep;
        const deadlineRuns = h.ran.slice(beforeDeadline);
        expect(deadlineRuns.map((r) => `${r.check}:${r.trigger}`).sort()).toEqual([
          "check-follow:deadline",
          "check-wait:deadline",
        ]);
        // Follow watch posted its final reply AND ended with followEndMessage.
        expect(h.delivered.some((d) => d.text.includes("last message before deadline"))).toBe(true);
        expect(h.delivered.some((d) => d.text.includes("Stopped following Kinslee"))).toBe(true);
        expect((yield* h.watch.watches).map((w) => w.who)).toEqual(["Dolma"]);

        // Non-follow Dolma recorded deadlineCheckedAt and does NOT repeat timer checks on subsequent sweeps.
        const overdueDolma = (yield* h.watch.watches)[0]!;
        expect(overdueDolma.deadlineCheckedAt).toBeDefined();
        const afterDeadline = h.ran.length;
        yield* TestClock.adjust("10 minutes");
        yield* h.watch.sweep;
        expect(h.ran).toHaveLength(afterDeadline);

        // User bumps Dolma -> deadlineCheckedAt cleared, so new deadline triggers one final check again.
        yield* h.watch.resolve({ id: overdueDolma.id, action: "bump", note: null });
        const bumped = (yield* h.watch.watches)[0]!;
        expect(bumped.deadlineCheckedAt).toBeUndefined();
        yield* TestClock.adjust("24 hours");
        yield* h.watch.sweep;
        expect(h.ran.slice(afterDeadline)).toEqual([
          expect.objectContaining({ check: "check-wait", trigger: "deadline" }),
        ]);
      }),
  );

  it.effect(
    "never overwrites concurrent cancel, same-ms watch replacement, or resolve('bump') during an in-flight runCheck",
    () =>
      Effect.gen(function* () {
        const enteredCancel = yield* Deferred.make<void>();
        const releaseCancel = yield* Deferred.make<void>();
        const enteredReplace = yield* Deferred.make<void>();
        const releaseReplace = yield* Deferred.make<void>();
        const enteredBump = yield* Deferred.make<void>();
        const releaseBump = yield* Deferred.make<void>();

        const h = yield* makeStreamHarness({
          // Long heartbeat window so multi-hour TestClock deadline jumps exercise deadline logic rather than heartbeat timeout.
          heartbeatTimeoutSeconds: 90_000,
          onRun: (call) =>
            Effect.gen(function* () {
              if (call.check === "check-cancel") {
                yield* Deferred.succeed(enteredCancel, undefined);
                yield* Deferred.await(releaseCancel);
                // Even if the in-flight check found a reply, a cancelled watch must stay deleted and post nothing!
                return { stdout: "stale reply after cancel", code: 0, stderr: "" };
              }
              if (call.check === "check-replace-old") {
                yield* Deferred.succeed(enteredReplace, undefined);
                yield* Deferred.await(releaseReplace);
                return { stdout: "stale reply from old check", code: 0, stderr: "" };
              }
              if (call.check === "check-bump") {
                yield* Deferred.succeed(enteredBump, undefined);
                yield* Deferred.await(releaseBump);
                return { stdout: "", code: 0, stderr: "" };
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));

        // 1. Concurrent cancel while check is in flight.
        yield* h.watch.watch({ ...dolma, who: "CancelMe", check: "check-cancel" });
        const f1 = yield* Effect.forkChild(h.watch.sweep);
        yield* Deferred.await(enteredCancel);
        yield* h.watch.cancel(dolma.threadId, "CancelMe");
        yield* Deferred.succeed(releaseCancel, undefined);
        yield* Fiber.join(f1);
        expect(yield* h.watch.watches).toEqual([]);
        expect(h.delivered).toEqual([]);

        // 2. Concurrent watch replacement at the EXACT SAME TestClock ms while check is in flight.
        yield* h.watch.watch({ ...dolma, who: "ReplaceMe", check: "check-replace-old" });
        const f2 = yield* Effect.forkChild(h.watch.sweep);
        yield* Deferred.await(enteredReplace);
        yield* h.watch.watch({ ...dolma, who: "ReplaceMe", check: "check-replace-new" });
        yield* Deferred.succeed(releaseReplace, undefined);
        yield* Fiber.join(f2);
        const afterReplace = yield* h.watch.watches;
        expect(afterReplace).toHaveLength(1);
        expect(afterReplace[0]!.check).toBe("check-replace-new");
        expect(h.delivered).toEqual([]);
        yield* h.watch.cancel(dolma.threadId, "ReplaceMe");

        // 3. Concurrent resolve("bump") while check is in flight preserves deadline, bumps, lastBumpAt, and cleared deadlineCheckedAt.
        const { watch: bumpW } = yield* h.watch.watch({
          ...dolma,
          who: "BumpMe",
          check: "check-bump",
          deadlineMs: 60_000,
        });
        const f3 = yield* Effect.forkChild(h.watch.sweep);
        yield* Deferred.await(enteredBump);
        yield* h.watch.resolve({ id: bumpW.id!, action: "bump", note: "ping again" });
        yield* Deferred.succeed(releaseBump, undefined);
        yield* Fiber.join(f3);
        const [afterBump] = yield* h.watch.watches;
        expect(afterBump!.bumps).toBe(1);
        expect(afterBump!.lastBumpAt).toBeDefined();
        expect(afterBump!.deadline).toBe(Date.parse("2026-12-23T20:00:00Z") + 86_400_000);
        expect(afterBump!.deadlineCheckedAt).toBeUndefined();

        // 4. resolve("bundled") clears deadlineCheckedAt on an event-driven watch without waking its thread.
        yield* h.watch.cancel(dolma.threadId, "BumpMe");
        const { watch: bundledEventW } = yield* h.watch.watch({
          ...dolma,
          who: "BundledEvent",
          check: "check-bundled-event",
          deadlineMs: 60_000,
        });
        yield* h.watch.sweep;
        yield* TestClock.adjust("2 minutes");
        yield* h.watch.sweep;
        const deliveredBeforeBundled = h.delivered.length;
        const bundledEventRes = yield* h.watch.resolve({
          id: bundledEventW.id!,
          action: "bundled",
          note: null,
        });
        expect(bundledEventRes.delivered).toBe(false);
        expect(bundledEventRes.threadClosed).toBe(false);
        expect(h.delivered).toHaveLength(deliveredBeforeBundled);
        expect(bundledEventRes.watch.deadlineCheckedAt).toBeUndefined();
        expect(bundledEventRes.watch.bundledAt).toBe(Date.parse("2026-12-23T20:02:00Z"));
      }),
  );

  it.effect(
    "re-reads fresh watch state across sweep() iterations so mid-sweep event updates never replay stale follow cursors, and sweep() does not steal semaphore-queued event checks",
    () =>
      Effect.gen(function* () {
        const w1Entered = yield* Deferred.make<void>();
        const w1Release = yield* Deferred.make<void>();
        let holdSlowW1 = false;
        let w2Reply = "";

        const h = yield* makeStreamHarness({
          heartbeatTimeoutSeconds: 3_600,
          onRun: (call) =>
            Effect.gen(function* () {
              if (call.check === "check-w2" && call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify({ events: [{ kind: "chat", key: "USA-FOLLOW" }], poll: true }),
                  "utf8",
                );
              }
              if (call.check === "check-w1" && holdSlowW1) {
                holdSlowW1 = false;
                yield* Deferred.succeed(w1Entered, undefined);
                yield* Deferred.await(w1Release);
              }
              if (call.check === "check-w2") {
                const out = w2Reply;
                w2Reply = "";
                return { stdout: out, code: 0, stderr: "" };
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* h.watch.watch({
          ...dolma,
          threadId: "t-w1",
          who: "SlowOne",
          check: "check-w1",
          everyMs: 60_000,
        });
        yield* h.watch.watch({
          ...dolma,
          threadId: "t-w2",
          who: "FollowTwo",
          check: "check-w2",
          everyMs: 60_000,
          follow: true,
        });
        // Prime both watches and start stream.
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":1,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;

        // Advance 2 minutes so BOTH W1 (poll) and W2 (hybrid poll) are due on the next sweep.
        yield* TestClock.adjust("2 minutes");
        holdSlowW1 = true;
        const sweepFiber = yield* Effect.forkChild(h.watch.sweep);
        yield* Deferred.await(w1Entered);

        // While W1 is in flight mid-sweep, an event wakes W2 -> posts message #1 and advances W2.cursor & W2.lastCheck.
        w2Reply = "FollowTwo: fresh message 1";
        h.spawned[0]!.emitStdout('{"id":2,"kind":"chat","key":"USA-FOLLOW"}\n');
        yield* h.streams.drain;
        yield* TestClock.adjust("500 millis");
        yield* h.watch.drain;
        expect(h.delivered).toHaveLength(1);
        const ranAfterEvent = h.ran.length;

        // Release W1 -> sweep moves to W2, re-reads fresh state (just checked 500ms ago), and skips redundant/stale run!
        yield* Deferred.succeed(w1Release, undefined);
        yield* Fiber.join(sweepFiber);
        expect(h.ran).toHaveLength(ranAfterEvent);
        expect(h.delivered).toHaveLength(1);

        // Next due poll for W2 passes the ADVANCED cursor (20:02:00.500Z), never the stale 20:00:00.000Z cursor.
        yield* TestClock.adjust("61 seconds");
        yield* h.watch.sweep;
        const lastW2 = h.ran.filter((r) => r.check === "check-w2").at(-1)!;
        expect(lastW2.since).toBe("2026-12-23T20:02:00.500Z");
      }),
  );

  it.effect(
    "does not let sweep() steal a coalesced event check while it waits for an eventConcurrency permit",
    () =>
      Effect.gen(function* () {
        const permitGates = yield* Queue.unbounded<Deferred.Deferred<void>>();
        let holdPermits = false;
        const h = yield* makeStreamHarness({
          heartbeatTimeoutSeconds: 3_600,
          onRun: (call) =>
            Effect.gen(function* () {
              if (call.eventsFile) {
                NodeFS.writeFileSync(
                  call.eventsFile,
                  JSON.stringify([{ kind: "chat", key: call.check }]),
                  "utf8",
                );
              }
              if (holdPermits && call.trigger === "event" && call.check !== "check-q4") {
                const g = yield* Deferred.make<void>();
                yield* Queue.offer(permitGates, g);
                yield* Deferred.await(g);
              }
              return { stdout: "", code: 0, stderr: "" };
            }),
        });
        yield* Effect.addFinalizer(() => h.close);

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        for (let i = 1; i <= 4; i++) {
          yield* h.watch.watch({
            ...dolma,
            threadId: `t-q${i}`,
            who: `Q${i}`,
            check: `check-q${i}`,
          });
        }
        yield* h.watch.sweep;
        h.spawned[0]!.emitStdout('{"id":1,"kind":"ready"}\n');
        yield* h.streams.drain;
        yield* h.watch.drain;
        const beforeEvents = h.ran.length;

        // Fill all 3 eventConcurrency permits with Q1..Q3.
        holdPermits = true;
        for (let i = 1; i <= 3; i++) {
          h.spawned[0]!.emitStdout(`{"id":${i + 1},"kind":"chat","key":"check-q${i}"}\n`);
        }
        yield* h.streams.drain;
        yield* TestClock.adjust("500 millis");
        const g1 = yield* Queue.take(permitGates);
        const g2 = yield* Queue.take(permitGates);
        const g3 = yield* Queue.take(permitGates);

        // Trigger Q4 and let its 500ms coalesce finish -> Q4 leaves pendingScheduled and waits for a semaphore permit.
        h.spawned[0]!.emitStdout('{"id":5,"kind":"chat","key":"check-q4"}\n');
        yield* h.streams.drain;
        yield* TestClock.adjust("500 millis");

        // sweep() ticks while Q4 is queued on eventConcurrency: MUST NOT steal Q4!
        yield* h.watch.sweep;
        expect(h.ran.slice(beforeEvents).some((r) => r.check === "check-q4")).toBe(false);

        // Release permits -> Q4 runs exactly ONCE with trigger="event".
        yield* Deferred.succeed(g1, undefined);
        yield* Deferred.succeed(g2, undefined);
        yield* Deferred.succeed(g3, undefined);
        yield* h.watch.drain;
        const q4Runs = h.ran.slice(beforeEvents).filter((r) => r.check === "check-q4");
        expect(q4Runs).toEqual([expect.objectContaining({ check: "check-q4", trigger: "event" })]);
      }),
  );
});
