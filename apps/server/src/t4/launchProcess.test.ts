// oxlint-disable effecttsgo/node-builtin-import -- compares real processes with Node's own.
import * as NodeChildProcess from "node:child_process";

import { describe, expect, it } from "@effect/vitest";

import * as LaunchProcess from "./launchProcess.ts";
import { useLauncher } from "./launchProcess.testkit.ts";

interface Limits {
  readonly timeoutMs: number;
  readonly maxBytes: number;
}

/** What t4 got from Node's own `execFile` before its starts left T3's main thread. */
const nodeExecFile = (command: string, args: ReadonlyArray<string>, limits: Limits) =>
  new Promise<unknown>((resolve) => {
    NodeChildProcess.execFile(
      command,
      [...args],
      { encoding: "buffer", timeout: limits.timeoutMs, maxBuffer: limits.maxBytes },
      (error, stdout, stderr) => {
        if (typeof error?.code === "string") resolve("rejects");
        else {
          resolve({ code: error ? error.code : 0, signal: error?.signal ?? null, stdout, stderr });
        }
      },
    );
  });

const sh = (script: string) => ["sh", ["-c", script]] as const;

describe("t4's process starts (AI-827)", () => {
  const { launcherPid, startedHere } = useLauncher();

  it("come out as Node's own execFile, and never start on this thread", async () => {
    const limits = { timeoutMs: 60_000, maxBytes: 1024 * 1024 };
    const cases: ReadonlyArray<readonly [string, ReadonlyArray<string>, Limits]> = [
      // Every byte value, and an exit code of its own.
      [
        process.execPath,
        [
          "-e",
          "process.stdout.write(Buffer.from(Array.from({length: 200_000}, (_, i) => i & 255))); process.stderr.write('why'); process.exitCode = 3",
        ],
        limits,
      ],
      [...sh("echo t4-at-limit; exec head -c 99990 /dev/zero"), { ...limits, maxBytes: 100_002 }],
      [...sh("echo t4-over-limit; exec cat /dev/zero"), { ...limits, maxBytes: 100_000 }],
      [...sh("echo t4-time-limit >/dev/null; exec sleep 1000"), { ...limits, timeoutMs: 50 }],
      ["t4-missing-command", [], limits],
    ];
    for (const [command, args, limit] of cases) {
      const before = await nodeExecFile(command, args, limit);
      const ownStarts = startedHere("").length;
      const now = await LaunchProcess.execFile(command, args, limit).catch(() => "rejects");
      expect(now).toEqual(before);
      expect(startedHere("")).toHaveLength(ownStarts);
    }
    await expect(LaunchProcess.execFile("t4-missing-command", [], limits)).rejects.toMatchObject({
      code: "ENOENT",
    });

    process.env.T4_LAUNCH_TEST = "set after the launcher started";
    try {
      const { stdout } = await LaunchProcess.execFile("printenv", ["T4_LAUNCH_TEST"], limits);
      expect(stdout.toString()).toBe("set after the launcher started\n");
    } finally {
      delete process.env.T4_LAUNCH_TEST;
    }
  });

  it("end and fail when the launcher dies, and the next one works", async () => {
    const child = LaunchProcess.spawn("sh", ["-c", "sleep 1000 & echo up; wait"], {
      detached: true,
      stdio: ["ignore", "pipe", "ignore"],
    });
    const closed = new Promise((resolve) => {
      child.on("close", (code: number | null, signal: string | null) => resolve({ code, signal }));
    });
    await new Promise((resolve) => child.stdout.once("data", resolve));
    process.kill((await launcherPid())!, "SIGKILL");
    // "close" needs the end of its output, so the command and the `sleep` it started are gone.
    expect(await closed).toEqual({ code: null, signal: "SIGKILL" });

    const next = await LaunchProcess.execFile("echo", ["again"], {
      timeoutMs: 60_000,
      maxBytes: 1024,
    });
    expect(next).toMatchObject({ code: 0, stdout: Buffer.from("again\n") });
  });
});
