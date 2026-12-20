// oxlint-disable effecttsgo/node-builtin-import -- tests assert real POSIX symlink replacement semantics.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it, assert, expect } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { makeAntigravitySharedLogin } from "./AntigravitySharedLogin.ts";

const instanceId = ProviderInstanceId.make("antigravity");

const tokenJson = (input: {
  readonly accessToken: string;
  readonly refreshToken: string;
  readonly email: string;
  readonly expiry: string;
}) =>
  JSON.stringify({
    token: {
      access_token: input.accessToken,
      token_type: "Bearer",
      refresh_token: input.refreshToken,
      expiry: input.expiry,
      expires_in: 3599,
    },
    auth_method: "consumer",
    id_token_email: input.email,
  });

let tempSeq = 0;

const atomicReplace = async (target: string, contents: string) => {
  tempSeq += 1;
  const tmp = `${target}.tmp-${tempSeq}`;
  await NodeFSP.writeFile(tmp, contents, { mode: 0o600 });
  await NodeFSP.rename(tmp, target);
};

const setupFixture = Effect.fn("setupFixture")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-ag-shared-login-" });
  const sharedPath = path.join(root, "shared", "antigravity-oauth-token");
  const makeProfile = Effect.fnUntraced(function* (name: string) {
    const profileDirectory = path.join(root, name);
    const acpDir = path.join(profileDirectory, "antigravity-acp");
    yield* fs.makeDirectory(acpDir, { recursive: true });
    const sharedLogin = makeAntigravitySharedLogin({
      instanceId,
      profileDirectory,
      sharedPath,
    });
    yield* Effect.addFinalizer(() => Effect.sync(() => sharedLogin.stopWatching()));
    return {
      profileDirectory,
      acpDir,
      tokenPath: path.join(acpDir, "antigravity-oauth-token"),
      sharedLogin,
    };
  });
  return {
    fs,
    sharedPath,
    first: yield* makeProfile("first"),
    other: yield* makeProfile("other"),
  };
});

it.layer(NodeServices.layer)("AntigravitySharedLogin", (it) => {
  it.effect(
    "promotes a fresher atomic token refresh back to the shared file and restores the symlink",
    () =>
      Effect.gen(function* () {
        const { fs, sharedPath, first, other } = yield* setupFixture();
        const older = tokenJson({
          accessToken: "access-v1",
          refreshToken: "refresh-alice",
          email: "alice@example.com",
          expiry: "2026-12-09T10:00:00Z",
        });
        const fresher = tokenJson({
          accessToken: "access-v2",
          refreshToken: "refresh-alice",
          email: "alice@example.com",
          expiry: "2026-12-09T11:00:00Z",
        });

        yield* first.sharedLogin.ensureLink();
        yield* other.sharedLogin.ensureLink();
        yield* fs.writeFileString(sharedPath, older);

        // Simulate agy 1.5.27 writeTokenFileAtomically replacing the symlink with a regular file.
        yield* Effect.promise(() => atomicReplace(first.tokenPath, fresher));
        assert.isFalse(
          (yield* Effect.promise(() => NodeFSP.lstat(first.tokenPath))).isSymbolicLink(),
        );

        yield* first.sharedLogin.syncIfClobbered();

        assert.isTrue(
          (yield* Effect.promise(() => NodeFSP.lstat(first.tokenPath))).isSymbolicLink(),
        );
        assert.equal(yield* fs.readLink(first.tokenPath), sharedPath);
        assert.equal(yield* fs.readFileString(sharedPath), fresher);
        assert.equal(yield* fs.readFileString(other.tokenPath), fresher);
      }),
  );

  it.effect(
    "does not let a stale refresh from an older account overwrite a newer shared dashboard login",
    () =>
      Effect.gen(function* () {
        const { fs, sharedPath, first } = yield* setupFixture();
        const bobLogin = tokenJson({
          accessToken: "access-bob",
          refreshToken: "refresh-bob",
          email: "bob@example.com",
          expiry: "2026-12-09T10:30:00Z",
        });
        const staleAliceRefresh = tokenJson({
          accessToken: "access-alice-late",
          refreshToken: "refresh-alice",
          email: "alice@example.com",
          expiry: "2026-12-09T12:00:00Z",
        });

        yield* first.sharedLogin.ensureLink();
        yield* fs.writeFileString(sharedPath, bobLogin);
        yield* Effect.promise(() => atomicReplace(first.tokenPath, staleAliceRefresh));

        yield* first.sharedLogin.syncIfClobbered();

        assert.equal(yield* fs.readLink(first.tokenPath), sharedPath);
        assert.equal(yield* fs.readFileString(sharedPath), bobLogin);
        assert.equal(yield* fs.readFileString(first.tokenPath), bobLogin);
      }),
  );

  it.effect("does not resurrect a signed-out shared login from a detached local file", () =>
    Effect.gen(function* () {
      const { fs, sharedPath, first } = yield* setupFixture();
      const stale = tokenJson({
        accessToken: "access-stale",
        refreshToken: "refresh-alice",
        email: "alice@example.com",
        expiry: "2026-12-09T12:00:00Z",
      });

      yield* first.sharedLogin.ensureLink();
      yield* Effect.promise(() => atomicReplace(first.tokenPath, stale));
      assert.isFalse(yield* fs.exists(sharedPath));

      yield* first.sharedLogin.syncIfClobbered();

      assert.isFalse(yield* fs.exists(sharedPath));
      assert.equal(yield* fs.readLink(first.tokenPath), sharedPath);
    }),
  );

  it.effect(
    "heals a pre-marker detached file whose refresh_token matches the shared login and leaves private files untouched",
    () =>
      Effect.gen(function* () {
        const { fs, sharedPath, first, other } = yield* setupFixture();
        const sharedOld = tokenJson({
          accessToken: "access-v1",
          refreshToken: "refresh-shared",
          email: "shared@example.com",
          expiry: "2026-12-09T10:00:00Z",
        });
        const detachedFresh = tokenJson({
          accessToken: "access-v2",
          refreshToken: "refresh-shared",
          email: "shared@example.com",
          expiry: "2026-12-09T11:30:00Z",
        });
        const privateToken = tokenJson({
          accessToken: "access-private",
          refreshToken: "refresh-private",
          email: "private@example.com",
          expiry: "2026-12-09T12:00:00Z",
        });

        yield* fs.makeDirectory(NodePath.dirname(sharedPath), { recursive: true });
        yield* fs.writeFileString(sharedPath, sharedOld);
        yield* fs.writeFileString(first.tokenPath, detachedFresh);
        yield* fs.writeFileString(other.tokenPath, privateToken);

        yield* first.sharedLogin.ensureLink();
        yield* other.sharedLogin.ensureLink();

        assert.equal(yield* fs.readLink(first.tokenPath), sharedPath);
        assert.equal(yield* fs.readFileString(sharedPath), detachedFresh);
        assert.isFalse(
          (yield* Effect.promise(() => NodeFSP.lstat(other.tokenPath))).isSymbolicLink(),
        );
        assert.equal(yield* fs.readFileString(other.tokenPath), privateToken);
      }),
  );

  it.effect("repairs a clobbered token automatically through the directory watcher", () =>
    Effect.gen(function* () {
      const { fs, sharedPath, first } = yield* setupFixture();
      const older = tokenJson({
        accessToken: "access-v1",
        refreshToken: "refresh-watch",
        email: "watch@example.com",
        expiry: "2026-12-09T10:00:00Z",
      });
      const fresher = tokenJson({
        accessToken: "access-v2",
        refreshToken: "refresh-watch",
        email: "watch@example.com",
        expiry: "2026-12-09T11:00:00Z",
      });

      yield* first.sharedLogin.ensureLink();
      yield* fs.writeFileString(sharedPath, older);
      yield* Effect.promise(() => atomicReplace(first.tokenPath, fresher));

      yield* Effect.promise(() =>
        expect
          .poll(async () => (await NodeFSP.lstat(first.tokenPath)).isSymbolicLink(), {
            timeout: 3000,
          })
          .toBe(true),
      );

      assert.equal(yield* fs.readLink(first.tokenPath), sharedPath);
      assert.equal(yield* fs.readFileString(sharedPath), fresher);
    }),
  );
});
