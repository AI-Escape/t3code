import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as FyiDigest from "./fyiDigest.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Store from "./T4Store.ts";

describe("t4 fyi digests", () => {
  it.effect(
    "delivers the first fyi, bundles the next ones, and sends them once the window passes",
    () => {
      const meta = new Map<string, string>();
      const delivered: Array<string> = [];
      const services = Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) => Effect.succeed(meta.get(key)),
          setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (input) =>
            Effect.sync(() => {
              delivered.push(input.text);
              return { delivery: "started", how: "" } as never;
            }),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed({ id, deletedAt: null, archivedAt: null } as never),
        }),
      );
      const fyi = (body: string) =>
        FyiDigest.queueIfRecent({ from: "t4-rm", fromTitle: "Release manager", to: "t4-pm", body });

      return Effect.gen(function* () {
        expect(yield* fyi("first")).toBe(false);
        yield* FyiDigest.noteDelivered("t4-rm", "t4-pm");
        yield* TestClock.adjust("1 minute");
        expect(yield* fyi("second")).toBe(true);
        expect(yield* fyi("third")).toBe(true);
        yield* FyiDigest.sweep;
        expect(delivered).toEqual([]);
        yield* TestClock.adjust("10 minutes");
        yield* FyiDigest.sweep;
        expect(delivered).toHaveLength(1);
        expect(delivered[0]).toContain("2 updates, bundled");
        expect(delivered[0]).toContain("second\n\n---\n\nthird");
        // The digest restarts the window.
        expect(yield* fyi("fourth")).toBe(true);
      }).pipe(Effect.provide(services));
    },
  );

  it.effect(
    "keeps the bundle when its delivery or a read fails, and delivers it once (AI-837)",
    () => {
      const meta = new Map<string, string>();
      const delivered: Array<string> = [];
      let broken: "deliver" | "thread" | "store" | "clear" | null = null;
      const accepted = new Set<string | undefined>();
      const services = Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) =>
            Effect.suspend(() =>
              broken === "store" && key.startsWith("fyi-queue")
                ? Effect.fail(new Error("disk") as never)
                : Effect.succeed(meta.get(key)),
            ),
          setMeta: (key: string, value: string) =>
            Effect.suspend(() =>
              broken === "clear" && value === "[]"
                ? Effect.fail(new Error("disk") as never)
                : Effect.sync(() => void meta.set(key, value)),
            ),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (input) =>
            Effect.suspend(() => {
              if (broken === "deliver")
                return Effect.fail(new T4Delivery.T4DeliveryError({ message: "box asleep" }));
              if (!accepted.has(input.idempotencyKey)) delivered.push(input.text);
              accepted.add(input.idempotencyKey);
              return Effect.succeed({ delivery: "started", how: "" } as never);
            }),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.suspend(() =>
              broken === "thread"
                ? Effect.fail(new Error("database is locked") as never)
                : Effect.succeed({ id, deletedAt: null, archivedAt: null } as never),
            ),
        }),
      );
      const fyi = (body: string) =>
        FyiDigest.queueIfRecent({ from: "t4-rm", fromTitle: "Release manager", to: "t4-pm", body });
      return Effect.gen(function* () {
        yield* FyiDigest.noteDelivered("t4-rm", "t4-pm");
        expect(yield* fyi("one")).toBe(true);
        broken = "store";
        // Can't be queued without reading the queue: the caller delivers it itself.
        expect(yield* fyi("two")).toBe(false);
        yield* TestClock.adjust("10 minutes");
        for (const part of ["store", "thread", "deliver", "clear"] as const) {
          broken = part;
          yield* FyiDigest.sweep;
        }
        broken = null;
        // Delivered but not cleared: a later update must not take the earlier one along again.
        expect(yield* fyi("three")).toBe(true);
        for (let i = 0; i < 3; i++) {
          yield* TestClock.adjust("10 minutes");
          yield* FyiDigest.sweep;
        }
        expect(delivered.map((text) => text.split("\n\n").slice(1))).toEqual([["one"], ["three"]]);
      }).pipe(Effect.provide(services));
    },
  );

  it.effect("delivers every fyi when several senders write at once or during a sweep", () => {
    const meta = new Map<string, string>();
    const delivered: Array<string> = [];
    const fyi = (from: string, body: string) =>
      FyiDigest.queueIfRecent({ from, fromTitle: from, to: "t4-pm", body });
    // As the file database: other callers run while one waits for its answer.
    const store = Layer.mock(T4Store.T4Store)({
      meta: (key: string) => Effect.yieldNow.pipe(Effect.map(() => meta.get(key))),
      setMeta: (key: string, value: string) =>
        Effect.yieldNow.pipe(Effect.map(() => void meta.set(key, value))),
    });
    const services = Layer.mergeAll(
      store,
      Layer.mock(T4Delivery.T4Delivery)({
        deliver: (input) =>
          Effect.gen(function* () {
            delivered.push(input.text);
            if (delivered.length === 1) expect(yield* fyi("t4-late", "late")).toBe(true);
            return { delivery: "started", how: "" } as never;
          }).pipe(Effect.provide(store)),
      }),
      Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed({ id, deletedAt: null, archivedAt: null } as never),
      }),
    );
    return Effect.gen(function* () {
      const senders = ["t4-one", "t4-two", "t4-three"];
      for (const from of senders) yield* FyiDigest.noteDelivered(from, "t4-pm");
      yield* Effect.all(
        senders.flatMap((from) => [fyi(from, `${from} a`), fyi(from, `${from} b`)]),
        { concurrency: "unbounded" },
      );
      yield* TestClock.adjust("9 minutes");
      yield* FyiDigest.noteDelivered("t4-late", "t4-pm");
      yield* TestClock.adjust("1 minute");
      yield* FyiDigest.sweep;
      expect(delivered).toHaveLength(3);
      for (const [index, from] of senders.entries()) {
        expect(delivered[index]).toContain(`${from} a\n\n---\n\n${from} b`);
      }
      yield* TestClock.adjust("9 minutes");
      yield* FyiDigest.sweep;
      expect(delivered).toHaveLength(4);
      expect(delivered[3]).toContain("late");
    }).pipe(Effect.provide(services));
  });
});
