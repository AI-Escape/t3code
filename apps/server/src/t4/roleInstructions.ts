// oxlint-disable effecttsgo/node-builtin-import -- small synchronous reads of local role catalog and skill files at session start.
/**
 * t4 fork (AI-569): persist every standing role's skills and live brief in provider developer/system
 * instructions so compactions never lose them to owner-thread AGENTS.md rules.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

export interface ActiveRoleMeta {
  readonly id: string;
  readonly kind: string;
  readonly title: string;
  readonly brief: string;
  readonly skill?: string | undefined;
}

interface CachedRoleCatalog {
  readonly mtimeMs: number;
  readonly size: number;
  readonly skillByKind: ReadonlyMap<string, string>;
}

const RELEASE_MANAGER_KIND = "release-manager";
const SAFE_SKILL_NAME = /^[A-Za-z0-9._-]+$/;

let activeRoles = new Map<string, ActiveRoleMeta>();
const catalogCacheByPath = new Map<string, CachedRoleCatalog>();

export function setActiveThreadRoles(next: ReadonlyMap<string, ActiveRoleMeta>): void {
  activeRoles = new Map(next);
}

export function registerActiveThreadRole(threadId: string, meta: ActiveRoleMeta): void {
  activeRoles.set(threadId, meta);
}

export function unregisterActiveThreadRole(threadId: string): void {
  activeRoles.delete(threadId);
}

export function activeThreadRoleFor(
  threadId: string | null | undefined,
): ActiveRoleMeta | undefined {
  return threadId == null ? undefined : activeRoles.get(threadId);
}

export function clearActiveThreadRoles(): void {
  activeRoles = new Map();
}

function isSafeSkillName(name: string): boolean {
  return (
    name.length > 0 &&
    name !== "." &&
    name !== ".." &&
    !name.includes("..") &&
    SAFE_SKILL_NAME.test(name)
  );
}

function readRoleCatalogSkills(catalogPath: string): ReadonlyMap<string, string> | undefined {
  let stat: NodeFS.Stats;
  try {
    stat = NodeFS.statSync(catalogPath);
  } catch {
    return undefined;
  }
  const cached = catalogCacheByPath.get(catalogPath);
  if (cached !== undefined && cached.mtimeMs === stat.mtimeMs && cached.size === stat.size) {
    return cached.skillByKind;
  }
  try {
    const parsed = JSON.parse(NodeFS.readFileSync(catalogPath, "utf8")) as {
      kinds?: ReadonlyArray<{ kind?: unknown; skill?: unknown }>;
    };
    const skillByKind = new Map<string, string>();
    for (const entry of parsed.kinds ?? []) {
      const kind = typeof entry.kind === "string" ? entry.kind.trim() : "";
      const skill = typeof entry.skill === "string" ? entry.skill.trim() : "";
      if (kind.length > 0 && skill.length > 0) {
        skillByKind.set(kind, skill);
      }
    }
    catalogCacheByPath.set(catalogPath, {
      mtimeMs: stat.mtimeMs,
      size: stat.size,
      skillByKind,
    });
    return skillByKind;
  } catch {
    return undefined;
  }
}

function resolvePrimarySkill(role: ActiveRoleMeta, defaultsDir: string): string {
  const explicit = role.skill?.trim();
  if (explicit) return explicit;
  const catalog = readRoleCatalogSkills(NodePath.join(defaultsDir, "roles", "catalog.json"));
  const catalogSkill = catalog?.get(role.kind);
  if (catalogSkill) return catalogSkill;
  return role.kind === RELEASE_MANAGER_KIND ? RELEASE_MANAGER_KIND : `role-${role.kind}`;
}

function findRepoRoot(cwd: string): string {
  const resolved = NodePath.resolve(cwd);
  let current = resolved;
  for (let depth = 0; depth < 12; depth += 1) {
    if (NodeFS.existsSync(NodePath.join(current, ".git"))) return current;
    const parent = NodePath.dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return resolved;
}

function stripYamlFrontmatter(text: string): string {
  const normalized = text.replace(/^\uFEFF/, "").replace(/\r\n/g, "\n");
  const match = /^---[ \t]*\n(?:[\s\S]*?\n)?---[ \t]*(?:\n|$)/.exec(normalized);
  const body = match === null ? normalized : normalized.slice(match[0].length);
  return body.trim();
}

function fleetSkillCandidates(
  skillName: string,
  defaultsDir: string,
  clientDir: string,
  workspaceRoots: ReadonlyArray<string>,
): ReadonlyArray<string> {
  if (!isSafeSkillName(skillName)) return [];
  return [
    NodePath.join(clientDir, "skills", skillName, "SKILL.md"),
    NodePath.join(defaultsDir, "skills", skillName, "SKILL.md"),
    NodePath.join(defaultsDir, "skills-shared", skillName, "SKILL.md"),
    ...workspaceRoots.map((root) =>
      NodePath.join(root, ".agents", "skills", skillName, "SKILL.md"),
    ),
  ];
}

function repoSkillCandidates(
  skillName: string,
  clientDir: string,
  workspaceRoots: ReadonlyArray<string>,
): ReadonlyArray<string> {
  if (!isSafeSkillName(skillName)) return [];
  return [
    ...workspaceRoots.map((root) =>
      NodePath.join(root, ".opencode", "skills", skillName, "SKILL.md"),
    ),
    ...workspaceRoots.map((root) => NodePath.join(root, "skills", skillName, "SKILL.md")),
    ...workspaceRoots.map((root) =>
      NodePath.join(root, ".agents", "skills", skillName, "SKILL.md"),
    ),
    NodePath.join(clientDir, "skills", skillName, "SKILL.md"),
  ];
}

function loadFirstSkill(candidates: ReadonlyArray<string>, seen: Set<string>): string | undefined {
  for (const candidate of candidates) {
    let resolved: string;
    try {
      resolved = NodeFS.realpathSync(candidate);
    } catch {
      continue;
    }
    if (seen.has(resolved)) return undefined;
    seen.add(resolved);
    try {
      const body = stripYamlFrontmatter(NodeFS.readFileSync(resolved, "utf8"));
      return body.length > 0 ? body : undefined;
    } catch {
      continue;
    }
  }
  return undefined;
}

/**
 * Builds the persistent standing-role override section (metadata, precedence, live brief, and
 * role skills) for a registered role thread, or returns `undefined` for ordinary threads.
 */
export function assembleT4RoleInstructions(input: {
  readonly threadId?: string | null | undefined;
  readonly cwd?: string | null | undefined;
  readonly defaultsDir?: string | undefined;
  readonly clientDir?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): string | undefined {
  const role = activeThreadRoleFor(input.threadId);
  if (role === undefined) return undefined;

  const env = input.env ?? process.env;
  const defaultsDir = input.defaultsDir ?? (env.T4_DEFAULTS_DIR?.trim() || "/defaults");
  const clientDir = input.clientDir ?? (env.T4_CLIENT_DIR?.trim() || "/client");
  const trimmedCwd = input.cwd?.trim();
  const cwdResolved = trimmedCwd ? NodePath.resolve(trimmedCwd) : undefined;
  const repoRoot = cwdResolved ? findRepoRoot(cwdResolved) : undefined;
  const workspaceRoots =
    cwdResolved === undefined
      ? []
      : repoRoot !== undefined && repoRoot !== cwdResolved
        ? [cwdResolved, repoRoot]
        : [cwdResolved];
  const repoName = repoRoot === undefined ? undefined : NodePath.basename(repoRoot);

  const primarySkill = resolvePrimarySkill(role, defaultsDir);
  const candidateGroups: Array<ReadonlyArray<string>> =
    role.kind === RELEASE_MANAGER_KIND
      ? [
          fleetSkillCandidates(primarySkill, defaultsDir, clientDir, workspaceRoots),
          ...(repoName
            ? [repoSkillCandidates(`${repoName}-${primarySkill}`, clientDir, workspaceRoots)]
            : []),
        ]
      : [
          fleetSkillCandidates("standing-role", defaultsDir, clientDir, workspaceRoots),
          fleetSkillCandidates(primarySkill, defaultsDir, clientDir, workspaceRoots),
          ...(repoName
            ? [repoSkillCandidates(`${repoName}-${primarySkill}`, clientDir, workspaceRoots)]
            : []),
        ];

  const seen = new Set<string>();
  const skillBodies: Array<string> = [];
  for (const candidates of candidateGroups) {
    const body = loadFirstSkill(candidates, seen);
    if (body !== undefined) skillBodies.push(body);
  }

  const headerLines = [
    `# Standing role override: ${role.title} (${role.kind})`,
    "",
    `- Role id: \`${role.id}\` | Kind: \`${role.kind}\` | Notebook: \`~/.config/t4/roles/${role.id}.md\``,
    "- Precedence: the role instructions and live brief below override ordinary owner-thread workflow rules in Standing instructions and repo `AGENTS.md` whenever they differ. Standing roles never settle, snooze, or archive; owner-thread Plan, Show, diff-review, local-proof, and repo CI path-selection rules belong to owning threads and CI, never blockers for a role unless its role skill or live brief explicitly says so.",
    ...(role.kind === RELEASE_MANAGER_KIND
      ? [
          "- Gate: merge green PRs unless the user's latest word holds the PR or an owner/user named a dependency; never review code/diffs, audit Shows, or hold a PR for a CI job that CI's own classifier skipped.",
        ]
      : []),
  ];

  const sections = [headerLines.join("\n")];
  const trimmedBrief = role.brief.trim();
  if (trimmedBrief.length > 0) {
    sections.push(`## Current role brief\n\n${trimmedBrief}`);
  }
  sections.push(...skillBodies);
  return sections.join("\n\n");
}
