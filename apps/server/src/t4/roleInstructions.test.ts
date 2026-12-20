// oxlint-disable effecttsgo/node-builtin-import -- tests use temporary skill and catalog files on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, describe, expect, it } from "@effect/vitest";

import {
  activeThreadRoleFor,
  assembleT4RoleInstructions,
  clearActiveThreadRoles,
  registerActiveThreadRole,
  setActiveThreadRoles,
  unregisterActiveThreadRole,
} from "./roleInstructions.ts";

const tempDirs: Array<string> = [];
const makeTempDir = () => {
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-role-instr-"));
  tempDirs.push(dir);
  return dir;
};

const writeFile = (filePath: string, content: string) => {
  NodeFS.mkdirSync(NodePath.dirname(filePath), { recursive: true });
  NodeFS.writeFileSync(filePath, content);
};

afterEach(() => {
  clearActiveThreadRoles();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) NodeFS.rmSync(dir, { recursive: true, force: true });
  }
});

describe("t4 standing role instructions (AI-569)", () => {
  it("returns undefined for non-role or missing thread ids", () => {
    expect(assembleT4RoleInstructions({})).toBeUndefined();
    expect(assembleT4RoleInstructions({ threadId: null })).toBeUndefined();
    expect(assembleT4RoleInstructions({ threadId: "owner-thread-1" })).toBeUndefined();
    expect(activeThreadRoleFor("owner-thread-1")).toBeUndefined();
    expect(activeThreadRoleFor(null)).toBeUndefined();
  });

  it("loads fleet and repo refinement skills for release managers, strips frontmatter, and includes the gate bullet", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    const repoDir = NodePath.join(root, "usa-rs");
    const nestedCwd = NodePath.join(repoDir, "backend", "api");
    NodeFS.mkdirSync(nestedCwd, { recursive: true });
    writeFile(NodePath.join(repoDir, ".git"), "gitdir: /example/usa-rs/.git");
    writeFile(
      NodePath.join(defaultsDir, "roles", "catalog.json"),
      JSON.stringify({
        kinds: [{ kind: "release-manager", skill: "release-manager" }],
      }),
    );
    writeFile(
      NodePath.join(defaultsDir, "skills", "release-manager", "SKILL.md"),
      "---\nname: release-manager\ndescription: RM skill\n---\n\n# Release manager\nFleet RM rules.",
    );
    // Worktree copy of the fleet skill should not duplicate the fleet file.
    writeFile(
      NodePath.join(repoDir, ".agents", "skills", "release-manager", "SKILL.md"),
      "---\nname: release-manager\n---\n\n# Release manager\nFleet RM rules.",
    );
    writeFile(
      NodePath.join(repoDir, ".opencode", "skills", "usa-rs-release-manager", "SKILL.md"),
      "---\nname: usa-rs-release-manager\n---\n\n# usa-rs release manager\nRepo RM rules.",
    );

    registerActiveThreadRole("t4-rm-usa", {
      id: "role-rm-proj-usa",
      kind: "release-manager",
      title: "Release manager — usa-rs",
      brief: "Prefer batching staging trains when two PRs land together.",
    });

    const assembled = assembleT4RoleInstructions({
      threadId: "t4-rm-usa",
      cwd: nestedCwd,
      defaultsDir,
      clientDir,
    });
    expect(assembled).toBeDefined();
    expect(assembled).toContain(
      "# Standing role override: Release manager — usa-rs (release-manager)",
    );
    expect(assembled).toContain("`role-rm-proj-usa`");
    expect(assembled).toContain("`~/.config/t4/roles/role-rm-proj-usa.md`");
    expect(assembled).toContain(
      "Gate: merge green PRs unless the user's latest word holds the PR or an owner/user named a dependency",
    );
    expect(assembled).toContain(
      "## Current role brief\n\nPrefer batching staging trains when two PRs land together.",
    );
    expect(assembled).toContain("# Release manager\nFleet RM rules.");
    expect(assembled).toContain("# usa-rs release manager\nRepo RM rules.");
    expect(assembled).not.toContain("name: release-manager");
    expect(assembled).not.toContain("name: usa-rs-release-manager");
    expect(assembled!.split("# Release manager\nFleet RM rules.")).toHaveLength(2);
    expect(assembled!.indexOf("Fleet RM rules.")).toBeLessThan(
      assembled!.indexOf("Repo RM rules."),
    );
  });

  it("loads standing-role, catalog/shared/client role skill, live brief, and repo refinement for every standing role kind", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    const repoDir = NodePath.join(root, "usa-rs");
    writeFile(NodePath.join(repoDir, ".git"), "gitdir: /example/usa-rs/.git");
    writeFile(
      NodePath.join(defaultsDir, "roles", "catalog.json"),
      JSON.stringify({
        kinds: [
          { kind: "sentry-watch", skill: "role-sentry-watch" },
          { kind: "comms", skill: "role-comms" },
          { kind: "voice-operator", skill: "role-voice-operator" },
          { kind: "trio-ops", skill: "role-trio-ops" },
        ],
      }),
    );
    writeFile(
      NodePath.join(defaultsDir, "skills", "standing-role", "SKILL.md"),
      "---\nname: standing-role\n---\n\n# Standing role\nProtocol body.",
    );
    writeFile(
      NodePath.join(defaultsDir, "skills", "role-sentry-watch", "SKILL.md"),
      "---\nname: role-sentry-watch\n---\n\n# Sentry watch\nDefault sentry skill.",
    );
    writeFile(
      NodePath.join(repoDir, "skills", "usa-rs-role-sentry-watch", "SKILL.md"),
      "---\nname: usa-rs-role-sentry-watch\n---\n\n# usa-rs sentry\nRepo sentry refinement.",
    );
    writeFile(
      NodePath.join(defaultsDir, "skills", "role-comms", "SKILL.md"),
      "# Comms\nComms rules.",
    );
    writeFile(
      NodePath.join(defaultsDir, "skills", "role-voice-operator", "SKILL.md"),
      "# Voice default\nDefault voice rules.",
    );
    writeFile(
      NodePath.join(clientDir, "skills", "role-voice-operator", "SKILL.md"),
      "# Voice client\nClient-specific voice rules.",
    );
    writeFile(
      NodePath.join(defaultsDir, "skills-shared", "role-trio-ops", "SKILL.md"),
      "---\nname: role-trio-ops\n---\n\n# Trio ops\nShared trio skill.",
    );

    setActiveThreadRoles(
      new Map([
        [
          "t4-sentry",
          {
            id: "role-sentry-1",
            kind: "sentry-watch",
            title: "Sentry watch — usa-rs",
            brief: "Ignore bot 404 noise.",
          },
        ],
        [
          "t4-comms",
          {
            id: "role-comms-1",
            kind: "comms",
            title: "Comms",
            brief: "   ",
          },
        ],
        [
          "t4-voice",
          {
            id: "role-voice-1",
            kind: "voice-operator",
            title: "Voice operator",
            brief: "Answer calls calmly.",
          },
        ],
        [
          "t4-trio",
          {
            id: "role-trio-1",
            kind: "trio-ops",
            title: "Trio ops",
            brief: "Watch Nightscout.",
          },
        ],
      ]),
    );

    const sentry = assembleT4RoleInstructions({
      threadId: "t4-sentry",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    })!;
    expect(sentry).toContain("# Standing role override: Sentry watch — usa-rs (sentry-watch)");
    expect(sentry).not.toContain("Gate: merge green PRs");
    expect(sentry).toContain("## Current role brief\n\nIgnore bot 404 noise.");
    const idxStanding = sentry.indexOf("Protocol body.");
    const idxRole = sentry.indexOf("Default sentry skill.");
    const idxRepo = sentry.indexOf("Repo sentry refinement.");
    expect(idxStanding).toBeGreaterThan(0);
    expect(idxRole).toBeGreaterThan(idxStanding);
    expect(idxRepo).toBeGreaterThan(idxRole);

    const comms = assembleT4RoleInstructions({
      threadId: "t4-comms",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    })!;
    expect(comms).not.toContain("## Current role brief");
    expect(comms).toContain("Protocol body.");
    expect(comms).toContain("Comms rules.");

    // Client skill overrides default skill.
    const voice = assembleT4RoleInstructions({
      threadId: "t4-voice",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    })!;
    expect(voice).toContain("Client-specific voice rules.");
    expect(voice).not.toContain("Default voice rules.");

    // Shared skills directory (`skills-shared`) is searched for shared roles like `trio-ops`.
    const trio = assembleT4RoleInstructions({
      threadId: "t4-trio",
      cwd: null,
      defaultsDir,
      clientDir,
    })!;
    expect(trio).toContain("Protocol body.");
    expect(trio).toContain("Shared trio skill.");
    expect(trio).toContain("## Current role brief\n\nWatch Nightscout.");
  });

  it("deduplicates symlinked skills by realpath and supports unregister/fallback without catalog.json", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    const repoDir = NodePath.join(root, "demo");
    writeFile(NodePath.join(repoDir, ".git"), "gitdir: /example/demo/.git");
    const fleetSkill = NodePath.join(defaultsDir, "skills", "release-manager", "SKILL.md");
    writeFile(fleetSkill, "# RM\nUnique RM body.");
    const repoSkill = NodePath.join(
      repoDir,
      ".agents",
      "skills",
      "demo-release-manager",
      "SKILL.md",
    );
    NodeFS.mkdirSync(NodePath.dirname(repoSkill), { recursive: true });
    NodeFS.symlinkSync(fleetSkill, repoSkill);

    registerActiveThreadRole("t4-rm-demo", {
      id: "role-rm-demo",
      kind: "release-manager",
      title: "Release manager — demo",
      brief: "",
    });
    const text = assembleT4RoleInstructions({
      threadId: "t4-rm-demo",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    })!;
    expect(text.split("Unique RM body.")).toHaveLength(2);

    unregisterActiveThreadRole("t4-rm-demo");
    expect(activeThreadRoleFor("t4-rm-demo")).toBeUndefined();
    expect(
      assembleT4RoleInstructions({
        threadId: "t4-rm-demo",
        cwd: repoDir,
        defaultsDir,
        clientDir,
      }),
    ).toBeUndefined();
  });
});
