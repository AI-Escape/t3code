import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Layer from "effect/Layer";
import { assert, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderSetupError, type ProviderAuthState } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as AcpErrors from "effect-acp/errors";
import type * as AcpSchema from "effect-acp/compat";

import {
  makeAntigravityAuth,
  type AntigravityAuth,
  type AntigravityAuthRuntime,
} from "./AntigravityAuth.ts";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAntigravitySharedLogin } from "./AntigravitySharedLogin.ts";

const instanceId = ProviderInstanceId.make("antigravity-auth-test");
const owner = "t3-auth-session-owner";
const otherOwner = "t3-auth-session-other";
const authorizationUrl =
  "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A51234%2F&state=test-state";
const callbackUrl = "http://127.0.0.1:51234/?state=test-state&code=test-code";
const loginUrl =
  "https://accounts.google.com/o/oauth2/auth?response_type=code&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback&state=login-state";

const initialized = {
  protocolVersion: 1,
  authMethods: [{ id: "oauth-personal", name: "Log in with Google" }],
  agentCapabilities: { auth: { logout: {} } },
} satisfies AcpSchema.InitializeResponse;
const started: AcpSessionRuntime.AcpSessionRuntimeStartResult = {
  sessionId: "native-session",
  initializeResult: initialized,
  sessionSetupResult: {
    sessionId: "native-session",
    models: {
      currentModelId: "gemini-test",
      availableModels: [{ modelId: "gemini-test", name: "Gemini test" }],
    },
  },
  modelConfigId: "model",
};

const phase = (auth: AntigravityAuth, value: ProviderAuthState["phase"], sessionId = owner) =>
  auth.controller.subscribe(sessionId).pipe(
    Stream.filter((state) => state.phase === value),
    Stream.runHead,
    Effect.map(Option.getOrThrow),
  );

const makeHarness = Effect.fn("makeAuthTestHarness")(function* (
  options: {
    readonly interactive?: boolean;
    readonly authorizationUrls?: ReadonlyArray<string>;
    readonly supportsLogout?: boolean;
    readonly beforeInitialize?: Effect.Effect<void>;
    readonly forwardCallback?: Effect.Effect<void, ProviderSetupError>;
    readonly codeLogin?: boolean;
    readonly sharedLogin?: ReturnType<typeof makeAntigravitySharedLogin>;
    readonly nativeLogout?: Effect.Effect<void>;
    readonly finishCodeLogin?: Effect.Effect<void>;
  } = {},
) {
  const loginCodes: string[] = [];
  const loginCode = yield* Deferred.make<void>();
  const authenticated = yield* Deferred.make<void, AcpErrors.AcpError>();
  const discovered = yield* Deferred.make<void, AcpErrors.AcpError>();
  const closed = yield* Deferred.make<void>();
  const authenticateCalled = yield* Deferred.make<void>();
  const events: string[] = [];
  let receiveAuthorizationUrl:
    | ((url: string) => Effect.Effect<void, AcpErrors.AcpError>)
    | undefined;
  let forwarded = 0;
  let catalog = ["previous-account-model"];
  const auth = yield* makeAntigravityAuth({
    instanceId,
    ...(options.sharedLogin === undefined ? {} : { sharedLogin: options.sharedLogin }),
    makeRuntime: (input) =>
      Effect.gen(function* () {
        receiveAuthorizationUrl = input.onAuthorizationUrl;
        events.push("process-open");
        yield* Effect.addFinalizer(() =>
          Effect.gen(function* () {
            events.push("process-close");
            yield* Deferred.succeed(closed, undefined);
          }),
        );
        // Like AcpSessionRuntime, `start` reuses one memoized initialize handshake.
        const initialize = yield* Effect.cached(
          Effect.gen(function* () {
            events.push("initialize");
            yield* options.beforeInitialize ?? Effect.void;
            return options.supportsLogout === false
              ? { ...initialized, agentCapabilities: {} }
              : initialized;
          }),
        );
        return {
          initialize: () => initialize,
          start: () =>
            Effect.gen(function* () {
              yield* initialize;
              events.push("authenticate");
              yield* Deferred.succeed(authenticateCalled, undefined);
              if (options.interactive !== false && input.onAuthorizationUrl) {
                for (const url of options.authorizationUrls ?? [authorizationUrl]) {
                  yield* input.onAuthorizationUrl(url);
                }
              }
              yield* Deferred.await(authenticated);
              events.push("session-new");
              yield* Deferred.await(discovered);
              return started;
            }),
          request: (method) =>
            Effect.gen(function* () {
              events.push(method);
              if (method === "logout") yield* options.nativeLogout ?? Effect.void;
              return {};
            }),
        } satisfies AntigravityAuthRuntime;
      }),
    onAuthenticated: () =>
      Effect.sync(() => {
        catalog = ["gemini-test"];
        events.push("catalog-published");
      }),
    onSignedOut: Effect.sync(() => {
      catalog = [];
      events.push("catalog-cleared");
    }),
    forwardCallback: () =>
      options.forwardCallback ??
      Effect.sync(() => {
        forwarded += 1;
      }),
    codeLogin: ({ onAuthorizationUrl }) =>
      Effect.gen(function* () {
        if (!options.codeLogin) return undefined;
        events.push("login-open");
        yield* Effect.addFinalizer(() => Effect.sync(() => events.push("login-close")));
        yield* onAuthorizationUrl(loginUrl);
        return {
          submit: (response: string) =>
            Effect.sync(() => loginCodes.push(response)).pipe(
              Effect.andThen(Deferred.succeed(loginCode, undefined)),
              Effect.asVoid,
            ),
          completed: Deferred.await(loginCode).pipe(
            Effect.andThen(options.finishCodeLogin ?? Effect.void),
          ),
        };
      }),
  });
  return {
    auth,
    authenticated,
    discovered,
    closed,
    authenticateCalled,
    events,
    catalog: () => catalog,
    forwarded: () => forwarded,
    loginCodes,
    receiveAuthorizationUrl: (url: string) =>
      Effect.suspend(() =>
        receiveAuthorizationUrl
          ? receiveAuthorizationUrl(url)
          : Effect.die("Authorization URL receiver is not ready."),
      ),
  };
});

const makeSharedProfiles = Effect.fn("makeSharedProfiles")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fs.makeTempDirectoryScoped();
  const sharedPath = path.join(directory, "shared-token");
  const profile = Effect.fnUntraced(function* (name: string) {
    const profileDirectory = path.join(directory, name);
    const acpDirectory = path.join(profileDirectory, "antigravity-acp");
    yield* fs.makeDirectory(acpDirectory, { recursive: true });
    const sharedLogin = makeAntigravitySharedLogin({ instanceId, profileDirectory, sharedPath });
    yield* Effect.addFinalizer(() => Effect.sync(() => sharedLogin.stopWatching()));
    return {
      token: path.join(acpDirectory, "antigravity-oauth-token"),
      sharedLogin,
    };
  });
  return { fs, sharedPath, first: yield* profile("first"), other: yield* profile("other") };
});

it.layer(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))("AntigravityAuth", (it) => {
  it.effect("native logout and re-auth share only the credential across two profiles", () =>
    Effect.gen(function* () {
      const { fs, sharedPath, first, other } = yield* makeSharedProfiles();
      yield* first.sharedLogin.ensureLink();
      yield* other.sharedLogin.ensureLink();
      yield* fs.writeFileString(first.token, "original credential");
      const harness = yield* makeHarness({
        codeLogin: true,
        sharedLogin: first.sharedLogin,
        nativeLogout: fs.remove(first.token).pipe(Effect.orDie),
        finishCodeLogin: fs
          .writeFileString(first.token, "replacement credential")
          .pipe(Effect.orDie),
      });

      yield* harness.auth.controller.logout(Effect.void);
      assert.isFalse(yield* fs.exists(sharedPath));
      assert.equal(yield* fs.readLink(first.token), sharedPath);
      assert.equal(yield* fs.readLink(other.token), sharedPath);

      const login = yield* harness.auth.controller.start(owner);
      const waiting = yield* Effect.raceFirst(
        phase(harness.auth, "waiting"),
        phase(harness.auth, "failed"),
      );
      assert.equal(waiting.phase, "waiting", waiting.message ?? undefined);
      yield* harness.auth.controller.respond!(owner, {
        instanceId,
        flowId: login.flowId!,
        interactionId: login.flowId!,
        response: { type: "credentials", values: { code: "test-code" } },
      });
      yield* Deferred.succeed(harness.authenticated, undefined);
      yield* Deferred.succeed(harness.discovered, undefined);
      const signedIn = yield* Effect.raceFirst(
        phase(harness.auth, "succeeded"),
        phase(harness.auth, "failed"),
      );
      assert.equal(signedIn.phase, "succeeded", signedIn.message ?? undefined);
      assert.equal(yield* fs.readFileString(sharedPath), "replacement credential");
      assert.equal(yield* fs.readFileString(other.token), "replacement credential");
    }),
  );

  it.effect("repairs the local link and preserves a newer login written during logout", () =>
    Effect.gen(function* () {
      const { fs, sharedPath, first, other } = yield* makeSharedProfiles();
      yield* first.sharedLogin.ensureLink();
      yield* other.sharedLogin.ensureLink();
      yield* fs.writeFileString(first.token, "original credential");
      const harness = yield* makeHarness({
        sharedLogin: first.sharedLogin,
        nativeLogout: fs
          .remove(first.token)
          .pipe(
            Effect.andThen(fs.writeFileString(other.token, "newer credential from another client")),
            Effect.orDie,
          ),
      });
      const result = yield* harness.auth.controller.logout(Effect.void).pipe(Effect.flip);
      assert.include(result.detail, "login changed during sign-out");
      assert.equal(yield* fs.readLink(first.token), sharedPath);
      assert.equal(yield* fs.readFileString(first.token), "newer credential from another client");
    }),
  );

  it.effect("keeps a private profile private after native logout", () =>
    Effect.gen(function* () {
      const { fs, sharedPath, first, other } = yield* makeSharedProfiles();
      yield* fs.writeFileString(first.token, "private credential");
      yield* fs.writeFileString(sharedPath, "shared credential");
      yield* first.sharedLogin.ensureLink();
      yield* other.sharedLogin.ensureLink();
      assert.equal(yield* fs.readFileString(first.token), "private credential");
      const harness = yield* makeHarness({
        sharedLogin: first.sharedLogin,
        nativeLogout: fs.remove(first.token).pipe(Effect.orDie),
      });
      yield* harness.auth.controller.logout(Effect.void);
      yield* first.sharedLogin.ensureLink();
      assert.isFalse(yield* fs.exists(first.token));
      assert.equal(yield* fs.readFileString(other.token), "shared credential");
    }),
  );

  it.effect(
    "promotes an atomic-rename code login and clears shared logout even after the symlink was replaced",
    () =>
      Effect.gen(function* () {
        const { fs, sharedPath, first, other } = yield* makeSharedProfiles();
        yield* first.sharedLogin.ensureLink();
        yield* other.sharedLogin.ensureLink();
        yield* fs.writeFileString(sharedPath, "original credential");

        // Simulate agy 1.5.27 replacing the symlink via atomic temp-file rename on login,
        // and calling ensureLink again during post-login runtime startup inside signIn.
        const atomicLogin = Effect.gen(function* () {
          const tmp = `${first.token}.tmp`;
          yield* fs.writeFileString(tmp, "atomic replacement credential");
          yield* fs.rename(tmp, first.token);
          yield* first.sharedLogin.ensureLink();
        }).pipe(Effect.orDie);

        const harness = yield* makeHarness({
          codeLogin: true,
          sharedLogin: first.sharedLogin,
          nativeLogout: fs.remove(first.token).pipe(Effect.orDie),
          finishCodeLogin: atomicLogin,
        });

        const login = yield* harness.auth.controller.start(owner);
        const waiting = yield* Effect.raceFirst(
          phase(harness.auth, "waiting"),
          phase(harness.auth, "failed"),
        );
        assert.equal(waiting.phase, "waiting", waiting.message ?? undefined);
        yield* harness.auth.controller.respond!(owner, {
          instanceId,
          flowId: login.flowId!,
          interactionId: login.flowId!,
          response: { type: "credentials", values: { code: "test-code" } },
        });
        yield* Deferred.succeed(harness.authenticated, undefined);
        yield* Deferred.succeed(harness.discovered, undefined);
        const signedIn = yield* Effect.raceFirst(
          phase(harness.auth, "succeeded"),
          phase(harness.auth, "failed"),
        );
        assert.equal(signedIn.phase, "succeeded", signedIn.message ?? undefined);
        assert.equal(yield* fs.readLink(first.token), sharedPath);
        assert.equal(yield* fs.readFileString(sharedPath), "atomic replacement credential");
        assert.equal(yield* fs.readFileString(other.token), "atomic replacement credential");

        // Simulate agy 1.5.27 replacing the symlink again before native logout runs.
        const detachedTmp = `${first.token}.detached`;
        yield* fs.writeFileString(detachedTmp, "detached credential");
        yield* fs.rename(detachedTmp, first.token);
        yield* harness.auth.controller.logout(Effect.void);
        assert.isFalse(yield* fs.exists(sharedPath));
        assert.equal(yield* fs.readLink(first.token), sharedPath);
      }),
  );

  it.effect("signs in through the CLI's code login, then authenticates a fresh process", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ codeLogin: true });
      const state = yield* harness.auth.controller.start(owner);
      const waiting = yield* phase(harness.auth, "waiting");
      assert.equal(waiting.authorizationUrl, loginUrl);
      assert.equal(waiting.interaction?.type, "credentials");
      const respond = (code: string) =>
        harness.auth.controller.respond!(owner, {
          instanceId,
          flowId: state.flowId!,
          interactionId: state.flowId!,
          response: { type: "credentials", values: { code } },
        });
      for (const invalid of [callbackUrl, "two words", ""]) {
        assert.isTrue(Exit.isFailure(yield* respond(invalid).pipe(Effect.exit)), invalid);
      }
      assert.equal((yield* respond("4/0Ab-code")).phase, "verifying");
      assert.deepEqual(harness.loginCodes, ["4/0Ab-code"]);

      yield* Deferred.succeed(harness.authenticated, undefined);
      yield* Deferred.succeed(harness.discovered, undefined);
      yield* phase(harness.auth, "succeeded");
      assert.deepEqual(harness.events, [
        "login-open",
        "login-close",
        "process-open",
        "initialize",
        "authenticate",
        "session-new",
        "catalog-published",
        "process-close",
      ]);
    }),
  );

  it.effect("keeps a remote flow private and waits for native auth and catalog discovery", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const state = yield* harness.auth.controller.start(owner);
      assert.isNotNull(state.flowId);
      const waiting = yield* phase(harness.auth, "waiting");
      assert.equal(waiting.authorizationUrl, authorizationUrl);

      const other = yield* phase(harness.auth, "waiting", otherOwner);
      assert.isNull(other.authorizationUrl);
      assert.isNull(other.flowId);
      const stolen = yield* harness.auth.controller
        .complete(otherOwner, { flowId: state.flowId!, callbackUrl })
        .pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(stolen));
      assert.equal(harness.forwarded(), 0);

      const verifying = yield* harness.auth.controller.complete(owner, {
        flowId: state.flowId!,
        callbackUrl,
      });
      assert.equal(verifying.phase, "verifying");
      assert.equal(harness.forwarded(), 1);
      assert.deepEqual(harness.catalog(), ["previous-account-model"]);

      yield* Deferred.succeed(harness.authenticated, undefined);
      yield* Deferred.succeed(harness.discovered, undefined);
      const succeeded = yield* phase(harness.auth, "succeeded");
      assert.deepEqual(harness.catalog(), ["gemini-test"]);
      assert.isNull(succeeded.authorizationUrl);
      assert.isNull(succeeded.expiresAt);
      assert.equal(harness.events.at(-1), "process-close");
    }),
  );

  it.effect("does not call callback HTTP success a successful Google sign-in", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const state = yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");
      yield* harness.auth.controller.complete(owner, { flowId: state.flowId!, callbackUrl });
      yield* Deferred.fail(
        harness.authenticated,
        AcpErrors.AcpRequestError.internalError(`access_denied ${callbackUrl}`),
      );
      const failed = yield* phase(harness.auth, "failed");
      assert.include(failed.message ?? "", "not approved");
      assert.notInclude(failed.message ?? "", "test-code");
      assert.isNull(failed.authorizationUrl);
      assert.deepEqual(harness.catalog(), ["previous-account-model"]);
      yield* Deferred.await(harness.closed);
    }),
  );

  it.effect("tells the user when the agent cannot reach Google", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ interactive: false });
      yield* harness.auth.controller.start(owner);
      yield* Deferred.await(harness.authenticateCalled);

      yield* TestClock.adjust("30 seconds");
      const stalled = yield* harness.auth.controller.subscribe(owner).pipe(
        Stream.filter((state) => state.message?.includes("Broken IPv6") === true),
        Stream.runHead,
        Effect.map(Option.getOrThrow),
      );
      assert.equal(stalled.phase, "starting");

      yield* TestClock.adjust("270 seconds");
      const failed = yield* phase(harness.auth, "failed");
      assert.include(failed.message ?? "", "could not reach Google");

      yield* harness.auth.onSignedInElsewhere;
      const cleared = yield* phase(harness.auth, "idle");
      assert.isNull(cleared.message);
    }),
  );

  it.effect("keeps the expired message once the Google link was shown", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");

      yield* TestClock.adjust("300 seconds");
      const failed = yield* phase(harness.auth, "failed");
      assert.equal(failed.message, "Google sign-in expired. Start sign-in again.");
    }),
  );

  it.effect("accepts direct local or cached completion without a callback RPC", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ interactive: false });
      yield* harness.auth.controller.start(owner);
      yield* Deferred.succeed(harness.authenticated, undefined);
      yield* Deferred.succeed(harness.discovered, undefined);
      yield* phase(harness.auth, "succeeded");
      assert.equal(harness.forwarded(), 0);
      assert.deepEqual(harness.catalog(), ["gemini-test"]);
    }),
  );

  it.effect("rejects mismatched callbacks without sending any HTTP request", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const state = yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");
      for (const invalidUrl of [
        callbackUrl.replace("51234", "51235"),
        callbackUrl.replace("test-state", "wrong-state"),
        callbackUrl.replace("/?", "/other?"),
        `${callbackUrl}&state=test-state`,
      ]) {
        const result = yield* harness.auth.controller
          .complete(owner, { flowId: state.flowId!, callbackUrl: invalidUrl })
          .pipe(Effect.exit);
        assert.isTrue(Exit.isFailure(result));
      }
      assert.equal(harness.forwarded(), 0);
      assert.equal((yield* phase(harness.auth, "waiting")).authorizationUrl, authorizationUrl);
      yield* harness.auth.controller.cancel(owner, state.flowId!);
    }),
  );

  it.effect("fails the flow when delivery fails after the requesting client disconnects", () =>
    Effect.gen(function* () {
      const deliveryGate = yield* Deferred.make<void>();
      const harness = yield* makeHarness({
        forwardCallback: Deferred.await(deliveryGate).pipe(
          Effect.andThen(
            Effect.fail(
              new ProviderSetupError({
                instanceId,
                operation: "complete",
                detail: "loopback refused",
              }),
            ),
          ),
        ),
      });
      const state = yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");
      const request = yield* harness.auth.controller
        .complete(owner, { flowId: state.flowId!, callbackUrl })
        .pipe(Effect.forkScoped);
      yield* phase(harness.auth, "verifying");
      yield* Fiber.interrupt(request);
      yield* Deferred.succeed(deliveryGate, undefined);
      const failed = yield* phase(harness.auth, "failed");
      assert.include(failed.message ?? "", "Could not deliver");
      yield* Deferred.await(harness.closed);
    }),
  );

  it.effect("cancel closes the owned process without forwarding a denial", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const state = yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");
      const wrongOwner = yield* harness.auth.controller
        .cancel(otherOwner, state.flowId!)
        .pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(wrongOwner));
      const cancelled = yield* harness.auth.controller.cancel(owner, state.flowId!);
      assert.equal(cancelled.phase, "cancelled");
      assert.isNull(cancelled.authorizationUrl);
      assert.equal(harness.forwarded(), 0);
      yield* Deferred.await(harness.closed);
      assert.deepEqual(harness.catalog(), ["previous-account-model"]);
    }),
  );

  it.effect("survives subscriber disconnect and does not replace a competing client's flow", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const first = yield* harness.auth.controller.start(owner);
      yield* phase(harness.auth, "waiting");
      const second = yield* harness.auth.controller.start(owner);
      assert.equal(first.flowId, second.flowId);
      const competing = yield* harness.auth.controller.start(otherOwner).pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(competing));
      const resumed = yield* phase(harness.auth, "waiting");
      assert.equal(resumed.flowId, first.flowId);
      assert.deepEqual(harness.events, ["process-open", "initialize", "authenticate"]);
      yield* harness.auth.controller.cancel(owner, first.flowId!);
    }),
  );

  it.effect("sign-out closes admission and every process before fresh native logout", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness();
      const processScope = yield* Scope.make();
      yield* Effect.addFinalizer(() => Scope.close(processScope, Exit.void));
      const stop = Effect.gen(function* () {
        harness.events.push("chat-close");
        yield* Scope.close(processScope, Exit.void);
      });
      yield* harness.auth.withProcess(stop, Effect.void).pipe(Scope.provide(processScope));
      const stopSessions = Effect.gen(function* () {
        harness.events.push("sessions-stop");
        const denied = yield* harness.auth
          .withProcess(
            Effect.void,
            Effect.sync(() => harness.events.push("late-process")),
          )
          .pipe(Effect.scoped, Effect.exit);
        assert.isTrue(Exit.isFailure(denied));
      });
      const result = yield* harness.auth.controller.logout(stopSessions);
      assert.equal(result.phase, "idle");
      assert.deepEqual(harness.events, [
        "sessions-stop",
        "chat-close",
        "process-open",
        "initialize",
        "logout",
        "catalog-cleared",
        "process-close",
      ]);
      assert.deepEqual(harness.catalog(), []);
      yield* harness.auth.withProcess(Effect.void, Effect.void).pipe(Effect.scoped);
    }),
  );
});
