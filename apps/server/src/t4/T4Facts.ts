/**
 * t4 fork: a thread's standing in t4's session tooling, for thread reads
 * (`t3_thread_list`, `t3_thread_read`, the operator API): its t4 state,
 * whether it is a release manager, its role and the thread that launched it,
 * what it owes and is owed, and the issues it has linked.
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { stateOf } from "./T4Threads.ts";

export type T4Role = "owner" | "pm" | "release-manager" | "role";

/**
 * A thread's role (AI-58): a release manager by the project's record or title;
 * else the role it was given (`set_thread_role`, the dashboard); else a PM by
 * "PM" in its title, which PM threads have carried by convention; else an
 * owner.
 */
export const roleOf = (
  thread: { readonly id: string; readonly title: string },
  isReleaseManager: boolean,
  given: ReadonlyMap<string, string>,
  standing = false,
): T4Role => {
  if (isReleaseManager) return "release-manager";
  if (standing) return "role";
  const set = given.get(thread.id);
  if (set === "pm" || set === "owner") return set;
  return /\bPM\b/.test(thread.title) ? "pm" : "owner";
};

export interface T4ThreadFacts {
  readonly state: string;
  readonly isReleaseManager: boolean;
  readonly role: T4Role;
  /** A standing role's kind and title (AI-140), when `role` is "role". */
  readonly roleKind: string | null;
  readonly roleTitle: string | null;
  readonly parentThreadId: string | null;
  readonly owes: number;
  readonly owedBy: number;
  readonly issues: ReadonlyArray<string>;
}

export const factsFor = Effect.fn("t4.factsFor")(function* (
  selected?: ReadonlyArray<OrchestrationV2ThreadShell>,
) {
  const facts = new Map<string, T4ThreadFacts>();
  if (selected?.length === 0) return facts;
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const now = yield* Clock.currentTimeMillis;
  const world = yield* ledger.world(selected);
  const ids = selected?.map((thread) => thread.id);
  const links = yield* store.issueLinks(ids);
  const roles = yield* store.threadRoles(ids);
  const parents = yield* store.spawnParents(ids);
  for (const thread of world.threads) {
    const id = thread.id;
    const f = ledger.facts(world, id);
    const standing = T4Ledger.standingRoleOf(world, id);
    facts.set(id, {
      state: stateOf(thread, now),
      isReleaseManager: f.isReleaseManager,
      role: roleOf(thread, f.isReleaseManager, roles, standing !== undefined),
      roleKind: standing?.kind ?? null,
      roleTitle: standing?.title ?? null,
      parentThreadId:
        parents.get(id) ??
        (thread.lineage.relationshipToParent === "fork" ? thread.lineage.parentThreadId : null),
      owes: f.owes,
      owedBy: f.owedBy,
      issues: links.filter((link) => link.threadId === id).map((link) => link.identifier),
    });
  }
  return facts;
});

/** The facts, or an empty map when the t4 services are absent or fail. */
export const optionalFactsFor = Effect.fn("t4.T4Facts.optionalFactsFor")(function* (
  threads: ReadonlyArray<OrchestrationV2ThreadShell>,
) {
  const ledger = yield* Effect.serviceOption(T4Ledger.T4Ledger);
  const store = yield* Effect.serviceOption(T4Store.T4Store);
  if (ledger._tag === "None" || store._tag === "None") return new Map<string, T4ThreadFacts>();
  return yield* factsFor(threads).pipe(
    Effect.provideService(T4Ledger.T4Ledger, ledger.value),
    Effect.provideService(T4Store.T4Store, store.value),
    Effect.orElseSucceed(() => new Map<string, T4ThreadFacts>()),
  );
});
