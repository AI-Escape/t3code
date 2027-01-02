import { expect, it } from "@effect/vitest";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as GitHubAppSignIn from "./GitHubAppSignIn.ts";
import * as GitHubCredentials from "./GitHubCredentials.ts";
import * as GitHubQuota from "./GitHubQuota.ts";
import * as GitHubRest from "./GitHubRest.ts";
import { linkGitHubPullRequestStack } from "./githubStackLink.ts";

const signedIn = Layer.mergeAll(
  Layer.succeed(
    GitHubCredentials.GitHubCredentials,
    GitHubCredentials.GitHubCredentials.of({
      get: (host) =>
        Effect.succeed({
          host,
          token: Redacted.make("token"),
          source: "gh" as const,
          fingerprint: "fp",
        }),
      saved: () => Effect.succeedNone,
      fingerprint: () => Effect.succeed("fp"),
      invalidate: () => Effect.void,
    }),
  ),
  Layer.succeed(
    GitHubAppSignIn.GitHubAppSignIn,
    GitHubAppSignIn.GitHubAppSignIn.of({
      enabled: false,
      token: () => Effect.succeedNone,
      invalidate: () => Effect.void,
      start: () => Effect.die("GitHub App sign-in is off"),
      wait: () => Effect.void,
      cancel: () => Effect.void,
    }),
  ),
);

interface FakePullRequest {
  readonly number: number;
  readonly head: string;
  readonly base: string;
}

/** A repository whose open PRs and stacks answer the Stacks and Pulls REST endpoints. */
const fakeRepository = (
  pullRequests: ReadonlyArray<FakePullRequest>,
  stacks: Array<{ number: number; layers: Array<number> }>,
  branches: {
    readonly protectedBranches?: ReadonlySet<string>;
    readonly lookup?: { readonly status: number; readonly body: string };
  } = {},
) => {
  const posts: Array<{ readonly path: string; readonly body: unknown }> = [];
  const gets: Array<string> = [];
  const toPull = (pr: FakePullRequest) => ({
    number: pr.number,
    head: { ref: pr.head },
    base: { ref: pr.base, repo: { default_branch: "main" } },
  });
  const toStack = (stack: { number: number; layers: Array<number> }) => ({
    id: stack.number,
    number: stack.number,
    url: `https://api.github.com/stacks/${stack.number}`,
    base: "main",
    pull_requests: stack.layers.map((number) => ({
      number,
      state: "open",
      head: { ref: pullRequests.find((pr) => pr.number === number)!.head },
    })),
  });
  const answer = (path: string, body: unknown): unknown => {
    const [route, query = ""] = path.replace("repos/acme/app/", "").split("?");
    const params = new URLSearchParams(query);
    if (route === "stacks" && body === undefined) {
      const number = Number(params.get("pull_request"));
      return stacks.filter((stack) => stack.layers.includes(number)).map(toStack);
    }
    const added = (body as { pull_requests: Array<number> } | undefined)?.pull_requests ?? [];
    if (route === "stacks") {
      const stack = { number: 900 + stacks.length, layers: added };
      stacks.push(stack);
      return toStack(stack);
    }
    const addTo = /^stacks\/(\d+)\/add$/.exec(route!);
    if (addTo) {
      const stack = stacks.find((candidate) => candidate.number === Number(addTo[1]))!;
      stack.layers.push(...added);
      return toStack(stack);
    }
    if (route === "pulls") {
      const head = params.get("head")!.replace("acme:", "");
      return pullRequests.filter((pr) => pr.head === head).map(toPull);
    }
    const branch = /^branches\/([^/]+)$/.exec(route!);
    if (branch) {
      const name = decodeURIComponent(branch[1]!);
      return { name, protected: branches.protectedBranches?.has(name) ?? false };
    }
    return toPull(pullRequests.find((pr) => `pulls/${pr.number}` === route)!);
  };
  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      const url = new URL(request.url);
      const path = `${url.pathname.slice(1)}${url.search}`;
      const body =
        request.body._tag === "Uint8Array"
          ? (JSON.parse(new TextDecoder().decode(request.body.body)) as unknown)
          : undefined;
      if (request.method === "POST") posts.push({ path, body });
      else gets.push(path.replace("repos/acme/app/", ""));
      const failed = path.startsWith("repos/acme/app/branches/") ? branches.lookup : undefined;
      return HttpClientResponse.fromWeb(
        request,
        new Response(failed?.body ?? JSON.stringify(answer(path, body)), {
          status: failed?.status ?? 200,
          headers: { "content-type": "application/json" },
        }),
      );
    }),
  );
  const layer = GitHubRest.layer.pipe(
    Layer.provide(Layer.mergeAll(signedIn, Layer.succeed(HttpClient.HttpClient, http))),
    Layer.provideMerge(GitHubQuota.layer),
    Layer.provideMerge(SourceControlRateLimit.layer),
  );
  return { layer, posts, gets, stacks };
};

const link = (number: number, repository: ReturnType<typeof fakeRepository>) =>
  linkGitHubPullRequestStack({ repository: "acme/app", host: "github.com", number }).pipe(
    Effect.provide(repository.layer),
  );

const chain: ReadonlyArray<FakePullRequest> = [
  { number: 1, head: "one", base: "main" },
  { number: 2, head: "two", base: "one" },
  { number: 3, head: "three", base: "two" },
];

it.effect("creates one stack, bottom to top, from a base-branch chain", () =>
  Effect.gen(function* () {
    const repository = fakeRepository(chain, []);
    const stack = yield* link(3, repository);
    expect(stack?.layers.map((layer) => layer.number)).toEqual([1, 2, 3]);
    expect(stack?.url).toBe("https://github.com/acme/app/stack/900");
    expect(repository.posts).toEqual([
      { path: "repos/acme/app/stacks", body: { pull_requests: [1, 2, 3] } },
    ]);
  }),
);

it.effect("extends the stack the layer below tops, and leaves a PR on main alone", () =>
  Effect.gen(function* () {
    const repository = fakeRepository(chain, [{ number: 7, layers: [1, 2] }]);
    expect((yield* link(3, repository))?.layers.map((layer) => layer.number)).toEqual([1, 2, 3]);
    expect(repository.posts).toEqual([
      { path: "repos/acme/app/stacks/7/add", body: { pull_requests: [3] } },
    ]);
    expect(yield* link(1, fakeRepository(chain, []))).toBeNull();
  }),
);

it.effect("refuses to branch a stack whose layer below already has one above it", () =>
  Effect.gen(function* () {
    const repository = fakeRepository(
      [...chain, { number: 4, head: "four", base: "one" }],
      [{ number: 7, layers: [1, 2] }],
    );
    const error = yield* Effect.flip(link(4, repository));
    expect(error._tag).toBe("GitHubStackBranchedError");
    expect(repository.posts).toEqual([]);
  }),
);

it.effect.each(["staging", "Staging", "release/2026.1", "t4"])(
  "leaves a PR on %s out of that branch's open release PR",
  (base) =>
    Effect.gen(function* () {
      const repository = fakeRepository(
        [
          { number: 1, head: base, base: "main" },
          { number: 2, head: "feature/a", base },
        ],
        [],
      );
      expect(yield* link(2, repository)).toBeNull();
      expect(repository.posts).toEqual([]);
      expect(repository.gets).toEqual(["stacks?pull_request=2", "pulls/2"]);
    }),
);

it.effect("stacks a feature chain on staging without its release PR", () =>
  Effect.gen(function* () {
    const repository = fakeRepository(
      [
        { number: 1, head: "staging", base: "main" },
        { number: 2, head: "feature/a", base: "staging" },
        { number: 3, head: "feature/b", base: "feature/a" },
      ],
      [],
    );
    expect((yield* link(3, repository))?.layers.map((layer) => layer.number)).toEqual([2, 3]);
    expect(repository.posts).toEqual([
      { path: "repos/acme/app/stacks", body: { pull_requests: [2, 3] } },
    ]);
    expect(repository.gets.filter((path) => path.startsWith("branches/"))).toEqual([
      "branches/feature%2Fa",
    ]);
  }),
);

const onLiveRc: ReadonlyArray<FakePullRequest> = [
  { number: 1, head: "live-rc", base: "main" },
  { number: 2, head: "feature/a", base: "live-rc" },
  { number: 3, head: "feature/b", base: "feature/a" },
  { number: 4, head: "hotfix", base: "main" },
];

it.effect("ends a stack at a protected branch, even when its own PR is already stacked", () =>
  Effect.gen(function* () {
    const protectedBranches = new Set(["live-rc"]);
    const alone = fakeRepository(onLiveRc, [], { protectedBranches });
    expect(yield* link(2, alone)).toBeNull();
    expect(alone.posts).toEqual([]);

    const chained = fakeRepository(onLiveRc, [], { protectedBranches });
    expect((yield* link(3, chained))?.layers.map((layer) => layer.number)).toEqual([2, 3]);

    // Top of its stack would be added to; anywhere lower would be refused as a branch.
    for (const layers of [
      [4, 1],
      [1, 4],
    ]) {
      const stacked = fakeRepository(onLiveRc, [{ number: 7, layers }], { protectedBranches });
      expect(yield* link(2, stacked)).toBeNull();
      expect(stacked.posts).toEqual([]);
    }
  }),
);

it.effect("stacks nothing when the branch lookup fails, and reports all but a missing branch", () =>
  Effect.gen(function* () {
    const failing = (status: number, body: string) =>
      fakeRepository(onLiveRc, [], { lookup: { status, body } });
    for (const [repository, tag] of [
      [failing(403, `{"message":"Forbidden"}`), "GitHubApiResponseError"],
      [failing(500, `{"message":"Server Error"}`), "GitHubApiResponseError"],
      [failing(200, `{"name":"live-rc"}`), "GitHubStackResponseInvalidError"],
    ] as const) {
      expect((yield* Effect.flip(link(2, repository)))._tag).toBe(tag);
      expect(repository.posts).toEqual([]);
    }
    const missing = failing(404, `{"message":"Branch not found"}`);
    expect(yield* link(2, missing)).toBeNull();
    expect(missing.posts).toEqual([]);
  }),
);
