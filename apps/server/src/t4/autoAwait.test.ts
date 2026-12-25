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

  it("unwraps shell/devbox/timeout wrappers and recognizes proof prep, python -m pytest, gate scripts and bounded waits (AI-698)", () => {
    for (const text of [
      "devbox run -- bash -c 'cd backend/api && ./scripts/test.sh tests/orders/test_quote.py'",
      "devbox run --full -- bash -c 'echo '\\''hi'\\'' && ./scripts/test.sh tests/orders/'",
      'timeout 590 devbox run -- bash -c "cd backend/api && ./scripts/test.sh tests/orders/"',
      "timeout 590 heavy --mem 3 -- node sweep.mjs",
      "timeout 590 bash -c 'devbox run -- ./scripts/test.sh tests/orders/'",
      "time timeout 580 devbox run -- bash -c 'cd backend/api && ./scripts/test.sh tests/'",
      "devbox run -- bash -c 'cd backend/api && .venv/bin/python -m pytest tests/orders/'",
      "python3 -m pytest tests/",
      "devbox run -- bash -c 'ty check app/'",
      "uv run ty check app/",
      "vue-tsc --noEmit",
      "pnpm vue-tsc --noEmit",
      "vite build",
      "pnpm vite build",
      "code-proof prepare --tests-cmd 'pnpm test'",
      "ai-proof prepare",
      "plan-proof prepare",
      "prod-proof prepare",
      "comms-proof prepare",
      "./scripts/run-order-simulation-gate.sh",
      "run-order-simulation-gate.sh",
      "timeout 300 bash -c 'until grep -q done log; do sleep 5; done'",
      "timeout -s TERM 180 /bin/bash -euo pipefail -c 'while ! curl -sf http://host; do sleep 2; done'",
      "/usr/bin/env FOO=1 nice -n 5 stdbuf -oL bash -lc 'pytest tests/'",
      'git commit -m "--watch" && pytest tests/',
      // Heredocs inside double-quoted command substitutions, container/unlisted wrappers,
      // and finite tail/compose wait forms (AI-698 review regressions).
      "git commit -m \"$(cat <<'EOF'\nfix: don't crash\nEOF\n)\" && ./scripts/test.sh tests/",
      "git commit -m \"$(cat <<'EOF'\nfix: crash\n\npnpm dev no longer crashes\nEOF\n)\" && pnpm test",
      "docker compose run --rm api pytest",
      "docker compose exec api pytest tests/",
      "python -m mypy app",
      "python -m ruff check app",
      "npx --prefix ui/web tsc --noEmit",
      "nohup choom -n 800 -- npm test -- journeys/a.spec.ts",
      "node node_modules/.bin/vitest run",
      "uv --directory backend run pytest",
      ". ./scripts/test.sh",
      "flock /tmp/check.lock ./scripts/check.sh",
      "xvfb-run -a playwright test",
      "sudo -u app pytest tests/",
      'tail --pid=$P -f /dev/null; heavy -- bash -c "npx playwright test e2e/"',
      "timeout 60 tail -f log; pytest",
      "docker compose up --wait db && pytest",
      "pnpm dev & npx playwright test",
    ]) {
      assert.isTrue(awaitsOnItsOwn(command(text)), text);
    }
    for (const text of [
      "bash -c 'pnpm dev'",
      "devbox run -- bash -c 'pnpm vitest --watch'",
      "bash -c 'echo pytest'",
      "git commit -m \"bash -c 'pytest'\"",
      "command -v pytest",
      "until grep -q done log; do sleep 5; done",
      "timeout 0 bash -c 'until grep -q done log; do sleep 5; done'",
      "timeout 0 tail -f log; pytest",
      "pnpm build && pnpm dev",
      "pnpm dev &",
      "heavy --mem 3",
      'bash -c "cd backend/api && $(cat $R/run_old.sh)"',
    ]) {
      assert.isFalse(awaitsOnItsOwn(command(text)), text);
    }
  });

  it("classifies non-daemon background tasks for omitted-ID t3_background_wait (AI-561)", () => {
    for (const text of [
      "python3 scripts/backfill.py",
      "ui-proof capture",
      "./scripts/dev up",
      "docker compose up -d postgres",
      "docker compose up --wait db && pytest",
      "pnpm vite build",
      'bash -c "cd backend/api && $(cat $R/run_old.sh)"',
      "timeout 300 bash -c 'until grep -q done log; do sleep 5; done'",
      'git commit -m "--watch"',
      "git commit -m \"$(cat <<'EOF'\nfix: crash\n\npnpm dev no longer crashes\nEOF\n)\" && pnpm test",
      'tail --pid=$P -f /dev/null; heavy -- bash -c "npx playwright test e2e/"',
      "timeout 60 tail -f log; pytest",
      "pnpm dev & npx playwright test",
    ]) {
      assert.isTrue(isNonDaemonBackgroundTask(command(text)), text);
    }
    assert.isTrue(isNonDaemonBackgroundTask({ taskId: "c1", kind: "command" }));
    assert.isTrue(isNonDaemonBackgroundTask({ taskId: "m1", kind: "monitor" }));
    for (const text of [
      "pnpm dev",
      "pnpm dev &",
      "pnpm build && pnpm dev",
      "vp run dev --share",
      "devbox run -- pnpm dev",
      "bash -c 'pnpm dev'",
      "devbox run -- bash -c 'pnpm vitest --watch'",
      "docker compose up api",
      "tail -f /var/log/app.log",
      "timeout 0 tail -f /var/log/app.log",
      "pnpm vitest --watch",
      "python3 -m http.server 10901",
      "uvicorn app.main:app --port 8000",
    ]) {
      assert.isFalse(isNonDaemonBackgroundTask(command(text)), text);
    }
    assert.isFalse(isNonDaemonBackgroundTask({ taskId: "s1", kind: "subagent" }));
  });
});
