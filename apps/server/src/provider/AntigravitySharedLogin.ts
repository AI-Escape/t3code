// @effect-diagnostics nodeBuiltinImport:off -- Node file identity and the cross-process lease protect a shared credential.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import { lock } from "proper-lockfile";
import { ProviderSetupError, type ProviderInstanceId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

const tokenName = "antigravity-oauth-token";
const privateMarkerName = ".t4-private-oauth";
const sharedMarkerName = ".t4-shared-oauth";
const WATCH_DEBOUNCE_MS = 150;
const errorCode = (cause: unknown) => (cause as NodeJS.ErrnoException | null)?.code;

interface TokenMetadata {
  readonly refreshToken: string | undefined;
  readonly email: string | undefined;
  readonly expiryMs: number | undefined;
}

const lstat = (path: string) =>
  NodeFSP.lstat(path, { bigint: true }).catch((cause: unknown) => {
    if (errorCode(cause) !== "ENOENT") throw cause;
    return undefined;
  });

const statIdentity = (stat: NodeFS.BigIntStats) =>
  `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}`;

const credentialStamp = async (path: string) => {
  const stat = await lstat(path);
  if (stat === undefined) return undefined;
  if (!stat.isFile()) throw new Error("Expected a shared credential file.");
  return statIdentity(stat);
};

const parseTokenMetadata = (raw: Buffer): TokenMetadata | undefined => {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.toString("utf8"));
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
  const record = parsed as Record<string, unknown>;
  const tokenObj =
    typeof record.token === "object" && record.token !== null && !Array.isArray(record.token)
      ? (record.token as Record<string, unknown>)
      : undefined;
  const refreshToken =
    typeof tokenObj?.refresh_token === "string" && tokenObj.refresh_token.length > 0
      ? tokenObj.refresh_token
      : undefined;
  const email =
    typeof record.id_token_email === "string" && record.id_token_email.length > 0
      ? record.id_token_email
      : undefined;
  const parsedExpiry =
    typeof tokenObj?.expiry === "string" ? Date.parse(tokenObj.expiry) : Number.NaN;
  const expiryMs = Number.isFinite(parsedExpiry) ? parsedExpiry : undefined;
  return { refreshToken, email, expiryMs };
};

const isSameLoginAccount = (candidate: TokenMetadata, shared: TokenMetadata): boolean => {
  if (candidate.refreshToken !== undefined && shared.refreshToken !== undefined) {
    return candidate.refreshToken === shared.refreshToken;
  }
  if (candidate.email !== undefined && shared.email !== undefined) {
    return candidate.email === shared.email;
  }
  return false;
};

const shouldPromoteRefresh = (
  candidate: { readonly meta: TokenMetadata; readonly mtimeNs: bigint },
  shared: { readonly meta: TokenMetadata; readonly mtimeNs: bigint },
): boolean => {
  if (!isSameLoginAccount(candidate.meta, shared.meta)) return false;
  if (candidate.meta.expiryMs !== undefined && shared.meta.expiryMs !== undefined) {
    return candidate.meta.expiryMs > shared.meta.expiryMs;
  }
  return candidate.mtimeNs > shared.mtimeNs;
};

const readTokenFile = (path: string) =>
  NodeFSP.readFile(path).catch((cause: unknown) => {
    if (errorCode(cause) === "ENOENT") return undefined;
    throw cause;
  });

const writeSharedAtomically = async (sharedPath: string, bytes: Buffer) => {
  const dir = NodePath.dirname(sharedPath);
  await NodeFSP.mkdir(dir, { recursive: true, mode: 0o700 });
  const tmp = NodePath.join(
    dir,
    `.${tokenName}.sync-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
  );
  try {
    await NodeFSP.writeFile(tmp, bytes, { mode: 0o600 });
    await NodeFSP.rename(tmp, sharedPath);
  } catch (cause) {
    await NodeFSP.unlink(tmp).catch(() => undefined);
    throw cause;
  }
};

const replaceWithSymlinkAtomically = async (profilePath: string, sharedPath: string) => {
  const dir = NodePath.dirname(profilePath);
  const tmpLink = NodePath.join(
    dir,
    `.${tokenName}.link-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}`,
  );
  try {
    await NodeFSP.symlink(sharedPath, tmpLink);
    await NodeFSP.rename(tmpLink, profilePath);
  } catch (cause) {
    await NodeFSP.unlink(tmpLink).catch(() => undefined);
    throw cause;
  }
};

/**
 * t4 fork: follows symlinks and returns a stamp only for an existing, non-empty credential file.
 * Any missing or unreadable path returns undefined so health checks never fail on it.
 */
export const readAntigravityCredentialStamp = async (path: string): Promise<string | undefined> => {
  const stat = await NodeFSP.stat(path, { bigint: true }).catch(() => undefined);
  if (stat === undefined || !stat.isFile() || stat.size === 0n) return undefined;
  return statIdentity(stat);
};

export function makeAntigravitySharedLogin(input: {
  readonly instanceId: ProviderInstanceId;
  readonly profileDirectory: string;
  readonly sharedPath: string;
}) {
  const { instanceId, profileDirectory, sharedPath } = input;
  const profileAcpDir = NodePath.join(profileDirectory, "antigravity-acp");
  const profilePath = NodePath.join(profileAcpDir, tokenName);
  const privateProfile = NodePath.join(profileAcpDir, privateMarkerName);
  const sharedMarker = NodePath.join(profileAcpDir, sharedMarkerName);
  const directory = NodePath.dirname(sharedPath);
  let watcher: NodeFS.FSWatcher | undefined;
  let debounceTimer: ReturnType<typeof setTimeout> | undefined;
  let activeWatchSync: Promise<void> | undefined;
  let authLeaseDepth = 0;
  let stopped = false;

  const issue = (operation: string, detail: string, cause?: unknown) =>
    new ProviderSetupError({ instanceId, operation, detail, cause });
  const linkIssue = (cause: unknown) =>
    issue("configure", "Could not link the shared Antigravity login.", cause);
  const changed = () =>
    issue("logout", "The shared Antigravity login changed during sign-out. Try again.");

  const isManagedSharedProfile = async (): Promise<boolean> => {
    if (await lstat(privateProfile)) return false;
    const stat = await lstat(profilePath);
    if (stat === undefined) return true;
    if (stat.isSymbolicLink()) {
      const target = await NodeFSP.readlink(profilePath).catch((cause: unknown) => {
        if (errorCode(cause) !== "ENOENT") throw cause;
        return undefined;
      });
      return target === undefined || NodePath.resolve(profileAcpDir, target) === sharedPath;
    }
    if (!stat.isFile()) return false;
    if (await lstat(sharedMarker)) return true;
    // Heal profiles detached by agy 1.5.27+ before .t4-shared-oauth existed when both share
    // the exact same OAuth refresh_token secret as the fleet's shared login.
    const [profileBytes, sharedBytes] = await Promise.all([
      readTokenFile(profilePath),
      readTokenFile(sharedPath),
    ]);
    const profileMeta = profileBytes ? parseTokenMetadata(profileBytes) : undefined;
    const sharedMeta = sharedBytes ? parseTokenMetadata(sharedBytes) : undefined;
    return (
      profileMeta?.refreshToken !== undefined &&
      profileMeta.refreshToken === sharedMeta?.refreshToken
    );
  };

  const usesSharedLogin = Effect.tryPromise({
    try: isManagedSharedProfile,
    catch: linkIssue,
  });

  const touchSharedMarker = async () => {
    await NodeFSP.mkdir(profileAcpDir, { recursive: true, mode: 0o700 });
    await NodeFSP.writeFile(sharedMarker, "", { mode: 0o600, flag: "wx" }).catch(
      (cause: unknown) => {
        if (errorCode(cause) !== "EEXIST") throw cause;
      },
    );
  };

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
                retries: { retries: 5, minTimeout: 25, maxTimeout: 150 },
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

  const withAuthLease = <A, E, R>(task: Effect.Effect<A, E, R>) =>
    withLock(
      Effect.acquireUseRelease(
        Effect.sync(() => {
          authLeaseDepth += 1;
        }),
        () => task,
        () =>
          Effect.sync(() => {
            authLeaseDepth = Math.max(0, authLeaseDepth - 1);
          }),
      ),
    );
  const repairClobberedUnlocked = Effect.fn("AntigravitySharedLogin.repairClobberedUnlocked")(
    function* (options: {
      readonly promoteUnconditionally: boolean;
      readonly promoteRefresh: boolean;
    }) {
      yield* Effect.tryPromise({
        try: async () => {
          for (let attempt = 0; attempt < 2; attempt++) {
            const before = await lstat(profilePath);
            if (before === undefined) {
              await NodeFSP.mkdir(directory, { recursive: true, mode: 0o700 });
              await touchSharedMarker();
              await NodeFSP.symlink(sharedPath, profilePath).catch((cause: unknown) => {
                if (errorCode(cause) !== "EEXIST") throw cause;
              });
              return;
            }
            if (before.isSymbolicLink()) {
              await touchSharedMarker();
              return;
            }
            if (!before.isFile()) return;
            const beforeId = statIdentity(before);
            const profileBytes = await readTokenFile(profilePath);
            if (profileBytes === undefined) continue;

            if (options.promoteUnconditionally) {
              if (profileBytes.length > 0) {
                await writeSharedAtomically(sharedPath, profileBytes);
              }
            } else if (options.promoteRefresh) {
              const profileMeta = parseTokenMetadata(profileBytes);
              const sharedStat = await lstat(sharedPath);
              if (profileMeta !== undefined && sharedStat?.isFile()) {
                const sharedBytes = await readTokenFile(sharedPath);
                const sharedMeta = sharedBytes ? parseTokenMetadata(sharedBytes) : undefined;
                if (
                  sharedMeta !== undefined &&
                  shouldPromoteRefresh(
                    { meta: profileMeta, mtimeNs: before.mtimeNs },
                    { meta: sharedMeta, mtimeNs: sharedStat.mtimeNs },
                  )
                ) {
                  await writeSharedAtomically(sharedPath, profileBytes);
                }
              }
            }

            const after = await lstat(profilePath);
            if (after === undefined || !after.isFile()) {
              continue;
            }
            if (statIdentity(after) !== beforeId) {
              continue;
            }
            await touchSharedMarker();
            await replaceWithSymlinkAtomically(profilePath, sharedPath);
            return;
          }
        },
        catch: linkIssue,
      });
    },
  );

  // Only acts when profilePath is already a regular file on a shared profile; never creates dirs.
  const syncIfClobbered = Effect.fn("AntigravitySharedLogin.syncIfClobbered")(function* () {
    if (authLeaseDepth > 0) return;
    const stat = yield* Effect.tryPromise({
      try: () => lstat(profilePath),
      catch: linkIssue,
    });
    if (stat === undefined || !stat.isFile()) return;
    if (!(yield* usesSharedLogin)) return;
    yield* withLock(
      repairClobberedUnlocked({ promoteUnconditionally: false, promoteRefresh: true }),
    );
  });

  const triggerWatchSync = () => {
    if (stopped || authLeaseDepth > 0 || activeWatchSync !== undefined) return;
    activeWatchSync = Effect.runPromise(syncIfClobbered().pipe(Effect.ignore)).finally(() => {
      activeWatchSync = undefined;
    });
  };

  const startWatching = () => {
    if (stopped || watcher !== undefined) return;
    try {
      const next = NodeFS.watch(profileAcpDir, { persistent: false }, (_eventType, filename) => {
        if (stopped) return;
        const name = filename === null ? null : filename.toString();
        if (name !== null && name !== tokenName) return;
        if (debounceTimer !== undefined) clearTimeout(debounceTimer);
        // @effect-diagnostics-next-line globalTimers:off -- NodeFS.watch callback debounces outside Effect fibers and unrefs the timer.
        debounceTimer = setTimeout(() => {
          debounceTimer = undefined;
          triggerWatchSync();
        }, WATCH_DEBOUNCE_MS);
        debounceTimer.unref();
      });
      next.on("error", () => {
        if (watcher === next) watcher = undefined;
        next.close();
      });
      watcher = next;
    } catch {
      // Directory may not exist yet; ensureLink() retries once it is created.
    }
  };

  const stopWatching = () => {
    stopped = true;
    if (debounceTimer !== undefined) {
      clearTimeout(debounceTimer);
      debounceTimer = undefined;
    }
    if (watcher !== undefined) {
      watcher.close();
      watcher = undefined;
    }
  };

  const ensureLink = Effect.fn("AntigravitySharedLogin.ensureLink")(function* () {
    if (!(yield* usesSharedLogin)) return;
    const stat = yield* Effect.tryPromise({
      try: () => lstat(profilePath),
      catch: linkIssue,
    });
    if (stat?.isFile()) {
      if (authLeaseDepth === 0) {
        yield* withLock(
          repairClobberedUnlocked({ promoteUnconditionally: false, promoteRefresh: true }),
        );
      }
    } else {
      yield* Effect.tryPromise({
        try: async () => {
          await NodeFSP.mkdir(directory, { recursive: true, mode: 0o700 });
          await touchSharedMarker();
          if (stat === undefined) {
            await NodeFSP.symlink(sharedPath, profilePath).catch((cause: unknown) => {
              if (errorCode(cause) !== "EEXIST") throw cause;
            });
          }
        },
        catch: linkIssue,
      });
    }
    startWatching();
  });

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

  const activeCredentialStamp: Effect.Effect<string | undefined> = syncIfClobbered().pipe(
    Effect.ignore,
    Effect.andThen(usesSharedLogin),
    Effect.flatMap((shared) =>
      Effect.promise(() => readAntigravityCredentialStamp(shared ? sharedPath : profilePath)),
    ),
    Effect.orElseSucceed(() => undefined),
  );

  return {
    ensureLink,
    syncIfClobbered,
    startWatching,
    stopWatching,
    credentialStamp: activeCredentialStamp,
    signIn: <A, E, R>(task: Effect.Effect<A, E, R>) =>
      usesSharedLogin.pipe(
        Effect.flatMap((shared) =>
          shared
            ? withAuthLease(
                repairClobberedUnlocked({
                  promoteUnconditionally: false,
                  promoteRefresh: true,
                }).pipe(
                  Effect.andThen(task),
                  Effect.tap(() =>
                    repairClobberedUnlocked({
                      promoteUnconditionally: true,
                      promoteRefresh: true,
                    }),
                  ),
                  Effect.onError(() =>
                    repairClobberedUnlocked({
                      promoteUnconditionally: false,
                      promoteRefresh: true,
                    }).pipe(
                      Effect.catch(() =>
                        Effect.logWarning("Could not restore the shared Antigravity login link."),
                      ),
                    ),
                  ),
                ),
              )
            : task,
        ),
      ),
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
      return yield* withAuthLease(
        Effect.gen(function* () {
          if ((yield* readStamp) !== stamp) return yield* changed();
          // agy unlinks GEMINI_HOME's symlink (or a clobbered regular file). Repair it even on error.
          const restoreLink = repairClobberedUnlocked({
            promoteUnconditionally: false,
            promoteRefresh: false,
          });
          const result = yield* task.pipe(
            Effect.tap(() => restoreLink),
            Effect.onExit((exit) =>
              Exit.isSuccess(exit)
                ? Effect.void
                : restoreLink.pipe(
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
