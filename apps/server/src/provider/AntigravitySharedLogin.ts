// @effect-diagnostics nodeBuiltinImport:off -- Node file identity and the cross-process lease protect a shared credential.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import { lock } from "proper-lockfile";
import { ProviderSetupError, type ProviderInstanceId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

const tokenName = "antigravity-oauth-token";
const errorCode = (cause: unknown) => (cause as NodeJS.ErrnoException | null)?.code;

const lstat = (path: string) =>
  NodeFSP.lstat(path, { bigint: true }).catch((cause: unknown) => {
    if (errorCode(cause) !== "ENOENT") throw cause;
    return undefined;
  });

const credentialStamp = async (path: string) => {
  const stat = await lstat(path);
  if (stat === undefined) return undefined;
  if (!stat.isFile()) throw new Error("Expected a shared credential file.");
  return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}`;
};

/**
 * t4 fork: follows symlinks and returns a stamp only for an existing, non-empty credential file.
 * Any missing or unreadable path returns undefined so health checks never fail on it.
 */
export const readAntigravityCredentialStamp = async (path: string): Promise<string | undefined> => {
  const stat = await NodeFSP.stat(path, { bigint: true }).catch(() => undefined);
  if (stat === undefined || !stat.isFile() || stat.size === 0n) return undefined;
  return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}`;
};

export function makeAntigravitySharedLogin(input: {
  readonly instanceId: ProviderInstanceId;
  readonly profileDirectory: string;
  readonly sharedPath: string;
}) {
  const { instanceId, profileDirectory, sharedPath } = input;
  const profilePath = NodePath.join(profileDirectory, "antigravity-acp", tokenName);
  const privateProfile = NodePath.join(profileDirectory, "antigravity-acp", ".t4-private-oauth");
  const directory = NodePath.dirname(sharedPath);
  const issue = (operation: string, detail: string, cause?: unknown) =>
    new ProviderSetupError({ instanceId, operation, detail, cause });
  const linkIssue = (cause: unknown) =>
    issue("configure", "Could not link the shared Antigravity login.", cause);
  const changed = () =>
    issue("logout", "The shared Antigravity login changed during sign-out. Try again.");

  const usesSharedLogin = Effect.tryPromise({
    try: async () => {
      if (await lstat(privateProfile)) return false;
      const stat = await lstat(profilePath);
      if (stat === undefined) return true;
      if (!stat.isSymbolicLink()) return false;
      const target = await NodeFSP.readlink(profilePath).catch((cause: unknown) => {
        if (errorCode(cause) !== "ENOENT") throw cause;
        return undefined;
      });
      return (
        target === undefined ||
        NodePath.resolve(NodePath.dirname(profilePath), target) === sharedPath
      );
    },
    catch: linkIssue,
  });

  const ensureLink = Effect.fn("AntigravitySharedLogin.ensureLink")(function* () {
    if (!(yield* usesSharedLogin)) return;
    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.mkdir(directory, { recursive: true, mode: 0o700 });
        await NodeFSP.symlink(sharedPath, profilePath).catch((cause: unknown) => {
          if (errorCode(cause) !== "EEXIST") throw cause;
        });
      },
      catch: linkIssue,
    });
  });

  const withLock = <A, E, R>(task: Effect.Effect<A, E, R>) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lockIssue = (cause?: unknown) =>
          issue(
            "credential-lock",
            "Could not lock the shared Antigravity login. Try again.",
            cause,
          );
        const compromised = yield* Deferred.make<never, ProviderSetupError>();
        const context = yield* Effect.context<never>();
        yield* Effect.acquireRelease(
          Effect.tryPromise({
            try: async () => {
              await NodeFSP.mkdir(directory, { recursive: true, mode: 0o700 });
              return await lock(sharedPath, {
                realpath: false,
                stale: 120_000,
                update: 10_000,
                onCompromised: (cause) =>
                  Effect.runSyncWith(context)(Deferred.fail(compromised, lockIssue(cause))),
              });
            },
            catch: lockIssue,
          }),
          (release) => Effect.promise(() => release().catch(() => undefined)),
        );
        return yield* Effect.raceFirst(task, Deferred.await(compromised));
      }),
    );

  const readStamp = Effect.tryPromise({
    try: () => credentialStamp(sharedPath),
    catch: (cause) => issue("logout", "Could not read the shared Antigravity login.", cause),
  });

  const clearLogin = Effect.fn("AntigravitySharedLogin.clearLogin")(function* (
    stamp: string | undefined,
  ) {
    const current = yield* readStamp;
    if (current === undefined) return;
    if (current !== stamp) return yield* changed();
    const removed = yield* Effect.tryPromise({
      try: async () => {
        // Inspect the file the rename actually moved. An agy process outside the lease may
        // replace it during logout; only restore to an empty path and let a later writer win.
        const staging = await NodeFSP.mkdtemp(NodePath.join(directory, ".antigravity-logout-"));
        const moved = NodePath.join(staging, tokenName);
        try {
          await NodeFSP.rename(sharedPath, moved);
          const sameLogin = (await credentialStamp(moved)) === stamp;
          if (!sameLogin) {
            await NodeFSP.link(moved, sharedPath).catch((cause: unknown) => {
              if (errorCode(cause) !== "EEXIST") throw cause;
            });
          }
          await NodeFSP.unlink(moved);
          return sameLogin;
        } finally {
          await NodeFSP.rmdir(staging).catch(() => undefined);
        }
      },
      catch: (cause) => issue("logout", "Could not clear the shared Antigravity login.", cause),
    });
    if (!removed) return yield* changed();
  }, Effect.uninterruptible);

  const activeCredentialStamp: Effect.Effect<string | undefined> = usesSharedLogin.pipe(
    Effect.flatMap((shared) =>
      Effect.promise(() => readAntigravityCredentialStamp(shared ? sharedPath : profilePath)),
    ),
    Effect.orElseSucceed(() => undefined),
  );

  return {
    ensureLink,
    credentialStamp: activeCredentialStamp,
    signIn: <A, E, R>(task: Effect.Effect<A, E, R>) =>
      usesSharedLogin.pipe(Effect.flatMap((shared) => (shared ? withLock(task) : task))),
    signOut: Effect.fn("AntigravitySharedLogin.signOut")(function* <A, E, R>(
      stopSessions: Effect.Effect<void, ProviderSetupError>,
      task: Effect.Effect<A, E, R>,
    ) {
      const before = yield* Effect.gen(function* () {
        const shared = yield* usesSharedLogin;
        return { shared, stamp: shared ? yield* readStamp : undefined };
      }).pipe(Effect.exit);
      yield* stopSessions;
      const { shared, stamp } = yield* before;
      if (!shared) {
        // A private token disappears on logout, so later launches need to remember its owner.
        yield* Effect.tryPromise({
          try: () =>
            NodeFSP.writeFile(privateProfile, "", { mode: 0o600, flag: "wx" }).catch(
              (cause: unknown) => {
                if (errorCode(cause) !== "EEXIST") throw cause;
              },
            ),
          catch: linkIssue,
        });
        return yield* task;
      }
      return yield* withLock(
        Effect.gen(function* () {
          if ((yield* readStamp) !== stamp) return yield* changed();
          // agy unlinks GEMINI_HOME's symlink. Repair it even when the native request fails.
          const result = yield* task.pipe(
            Effect.tap(() => ensureLink()),
            Effect.onExit((exit) =>
              Exit.isSuccess(exit)
                ? Effect.void
                : ensureLink().pipe(
                    Effect.catch(() =>
                      Effect.logWarning("Could not restore the shared Antigravity login link."),
                    ),
                  ),
            ),
          );
          yield* clearLogin(stamp);
          return result;
        }),
      );
    }),
  };
}
