import { assert, describe, it } from "@effect/vitest";

import { awaitsOnItsOwn, isNonDaemonBackgroundTask } from "./autoAwait.ts";

describe("awaitsOnItsOwn", () => {
  const command = (text: string) => ({ taskId: "b1", kind: "command" as const, command: text });

  it("waits on checks, tests, builds, ui-proof, scripts/dev, devbox jobs, heavy jobs and Monitors, not on what is left running", () => {
    for (const text of [
      "./scripts/check.sh --changed > ~/artifacts/x/check.log 2>&1",
      "cd backend && uv run pytest tests/",
      "./.t4-test.sh src/t4/T4Delivery.test.ts",
      "pnpm vitest run src/a.test.ts",
      "pnpm run typecheck",
      "vp test run apps/web/src/x.test.ts",
      "npx playwright test e2e/",
      "docker compose build web",
      "cargo test -p core",
      "ui-proof capture --route /orders",
      "/defaults/bin/ui-proof walk scripts/walk.mjs",
      "./scripts/dev reset",
      "scripts/dev.sh --rebuild",
      "devbox job -- python3 replay.py",
      "devbox job --cpus 8 --max-hours 2 -- bash -c 'python3 -m app.jobs.replay'",
      "devbox job --no-setup -- python3 run.py",
      "/defaults/bin/devbox job -- python3 run.py",
      "devbox job attach b4b85570978a",
      "heavy --mem 6 -- python3 replay.py",
      "cd backend/api && heavy python3 replay.py",
      "SENTRY_DISABLED=1 heavy -- uv run python replay.py",
      "/defaults/bin/heavy -- python3 replay.py",
    ]) {
      assert.isTrue(awaitsOnItsOwn(command(text)), text);
    }
    assert.isTrue(awaitsOnItsOwn({ taskId: "m1", kind: "monitor" }));
    for (const text of [
      "pnpm dev",
      "vp run dev --share",
      "docker compose up api",
      "tail -f server.log",
      "pnpm vitest --watch",
      "./scripts/dev --watch",
      "ui-proof --serve",
      "python3 -m http.server 10901",
      "cat <<'EOF' > notes.md\nrun the pytest suite later\nEOF",
      'git commit -m "make vitest quieter" && git push',
      "devbox job",
      "devbox job list",
      "devbox job ls",
      "devbox job log b4b85570978a",
      "devbox job cancel b4b85570978a",
      "devbox job stop b4b85570978a",
      "devbox job --help",
      "devbox job -h",
      "devbox job help",
      "devbox run -- pnpm dev",
      'echo "devbox job -- python3 replay.py"',
      "heavy",
      "heavy --help",
      "heavy -h",
      "rg heavy src/",
      "python3 server.py --mode heavy --port 8000",
      "echo heavy traffic",
    ]) {
      assert.isFalse(awaitsOnItsOwn(command(text)), text);
    }
    assert.isFalse(awaitsOnItsOwn({ taskId: "s1", kind: "subagent" }));
  });

  it("classifies non-daemon background tasks for omitted-ID t3_background_wait (AI-561)", () => {
    for (const text of [
      "python3 scripts/backfill.py",
      "ui-proof capture",
      "./scripts/dev up",
      "docker compose up -d postgres",
      "pnpm vite build",
    ]) {
      assert.isTrue(isNonDaemonBackgroundTask(command(text)), text);
    }
    assert.isTrue(isNonDaemonBackgroundTask({ taskId: "c1", kind: "command" }));
    assert.isTrue(isNonDaemonBackgroundTask({ taskId: "m1", kind: "monitor" }));
    for (const text of [
      "pnpm dev",
      "vp run dev --share",
      "docker compose up api",
      "tail -f /var/log/app.log",
      "pnpm vitest --watch",
      "python3 -m http.server 10901",
      "uvicorn app.main:app --port 8000",
    ]) {
      assert.isFalse(isNonDaemonBackgroundTask(command(text)), text);
    }
    assert.isFalse(isNonDaemonBackgroundTask({ taskId: "s1", kind: "subagent" }));
  });
});
