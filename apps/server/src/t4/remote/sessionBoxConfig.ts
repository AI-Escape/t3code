// oxlint-disable effecttsgo/node-builtin-import -- synchronous config/keypair loading from ~/.config/t4.
/**
 * t4 fork (AI-770): Session Box configuration loader (`~/.config/t4/devbox.json` `sessionBoxes`
 * block + env overrides) and Ed25519 keypair provisioning (`~/.config/t4/session-box-ed25519.pem`).
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

export type SessionBoxPricingMode = "spot-first" | "on-demand";

export interface DevPortRange {
  readonly lo: number;
  readonly hi: number;
}

export interface SessionBoxConfig {
  readonly enabled: boolean;
  readonly client: string;
  readonly projects: ReadonlyArray<string>;
  readonly relayProxyUrl: string | null;
  readonly previewProxyUrl: string | null;
  readonly relayIp: string | null;
  readonly sgId?: string | null;
  readonly relayAz?: string | null;
  readonly relayAzId?: string | null;
  readonly idleMinutes: number;
  readonly deleteStoppedAfterHours: number;
  readonly snapshotRetentionDays: number;
  readonly maxRunning: number;
  readonly maxSnapshotBytes: number;
  readonly instanceType: string | null;
  readonly pricingMode: SessionBoxPricingMode;
  readonly ed25519KeyPath: string;
  readonly snapshotDir: string;
  readonly activeIndexPath: string;
  readonly mockEndpoint: string | null;
  readonly devboxBin: string;
  readonly devPortRange: DevPortRange | null;
  readonly mopePublicHost: string | null;
  readonly worktreesDir: string;
}

export interface SessionBoxKeyPair {
  readonly privateKeyPath: string;
  readonly publicKeyPath: string;
  readonly privateKeyPem: string;
  readonly publicKeyPem: string;
  readonly publicKeyB64: string;
  readonly privateKey: NodeCrypto.KeyObject;
  readonly publicKey: NodeCrypto.KeyObject;
}

interface RawDevboxSessionBoxesJson {
  readonly enabled?: unknown;
  readonly projects?: unknown;
  readonly relayProxyUrl?: unknown;
  readonly previewProxyUrl?: unknown;
  readonly relayPrivateIp?: unknown;
  readonly relayIp?: unknown;
  readonly sgId?: unknown;
  readonly securityGroupId?: unknown;
  readonly relayAz?: unknown;
  readonly relayAzId?: unknown;
  readonly idleMinutes?: unknown;
  readonly deleteStoppedAfterHours?: unknown;
  readonly snapshotRetentionDays?: unknown;
  readonly maxRunning?: unknown;
  readonly maxSnapshotBytes?: unknown;
  readonly instanceType?: unknown;
  readonly pricingMode?: unknown;
  readonly ed25519KeyPath?: unknown;
  readonly snapshotDir?: unknown;
  readonly activeIndexPath?: unknown;
  readonly mockEndpoint?: unknown;
  readonly devboxBin?: unknown;
}

const DEFAULT_IDLE_MINUTES = 10;
const DEFAULT_DELETE_STOPPED_HOURS = 4;
const DEFAULT_SNAPSHOT_RETENTION_DAYS = 30;
const DEFAULT_MAX_RUNNING = 150;
/**
 * The worktree's size before packing: 2 GiB, the most the dashboard's setting allows. A separate
 * limit on the packed answer protects T3's memory, and 610 MB of build output packs to 109 MB.
 */
const DEFAULT_MAX_SNAPSHOT_BYTES = 2_147_483_648;
const DEFAULT_DEVBOX_BIN = "/defaults/bin/devbox";
const DEFAULT_WORKTREES_DIR = "/t3/worktrees";

const nonEmptyString = (value: unknown): string | null =>
  typeof value === "string" && value.trim().length > 0 ? value.trim() : null;

const parsePositiveNumber = (value: unknown, fallback: number): number => {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed) && parsed > 0) return parsed;
  }
  return fallback;
};

const parseNonNegativeNumber = (value: unknown, fallback: number): number => {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value === "string" && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed) && parsed >= 0) return parsed;
  }
  return fallback;
};

export function parseDevPortRange(raw: string | null | undefined): DevPortRange | null {
  const trimmed = raw?.trim();
  if (!trimmed) return null;
  const match = /^(\d{2,5})\s*-\s*(\d{2,5})$/.exec(trimmed);
  if (!match) return null;
  const lo = Number.parseInt(match[1]!, 10);
  const hi = Number.parseInt(match[2]!, 10);
  if (!Number.isInteger(lo) || !Number.isInteger(hi) || lo < 1024 || hi > 65535 || hi <= lo) {
    return null;
  }
  return { lo, hi };
}

function derivePreviewProxyUrl(relayProxyUrl: string | null): string | null {
  if (relayProxyUrl === null) return null;
  try {
    const parsed = new URL(relayProxyUrl);
    if (parsed.port === "7050") {
      parsed.port = "7052";
      return parsed.toString().replace(/\/$/, "");
    }
    return null;
  } catch {
    return null;
  }
}

function readDevboxSessionBoxesBlock(devboxConfigPath: string): RawDevboxSessionBoxesJson | null {
  try {
    const raw = JSON.parse(NodeFS.readFileSync(devboxConfigPath, "utf8")) as {
      sessionBoxes?: unknown;
    };
    if (typeof raw?.sessionBoxes === "object" && raw.sessionBoxes !== null) {
      return raw.sessionBoxes as RawDevboxSessionBoxesJson;
    }
    return null;
  } catch {
    return null;
  }
}

function homeDirOf(env: NodeJS.ProcessEnv): string {
  return env.HOME?.trim() || NodeOS.homedir();
}

function resolveClientName(env: NodeJS.ProcessEnv): string {
  const explicit = nonEmptyString(env.T4_CLIENT);
  if (explicit !== null) return explicit;
  const label = nonEmptyString(env.T4_LABEL);
  if (label !== null) return label.startsWith("t4-") ? label.slice(3) : label;
  return "local";
}

function parseProjectList(raw: unknown): ReadonlyArray<string> {
  if (Array.isArray(raw)) {
    return raw
      .map((entry) => nonEmptyString(entry))
      .filter((entry): entry is string => entry !== null);
  }
  if (typeof raw === "string") {
    return raw
      .split(",")
      .map((entry) => entry.trim())
      .filter((entry) => entry.length > 0);
  }
  return [];
}

const DEFAULT_BOX_FILES_PORT = 3774;

/** Where boxes send their files (AI-923), `T4_BOX_FILES_PORT`. Null when that is 0: off. */
export function boxFilesPort(env: NodeJS.ProcessEnv): number | null {
  const port = Number(nonEmptyString(env.T4_BOX_FILES_PORT) ?? DEFAULT_BOX_FILES_PORT);
  if (port === 0) return null;
  return Number.isInteger(port) && port > 0 && port < 65_536 ? port : DEFAULT_BOX_FILES_PORT;
}

/**
 * Loads Session Box configuration from `~/.config/t4/devbox.json` (`sessionBoxes` block)
 * layered with `T4_SESSION_BOX_*` environment overrides. When neither configures any projects,
 * `projects` is empty and opt-in stays off (zero behavior change).
 */
export function loadSessionBoxConfig(env: NodeJS.ProcessEnv = process.env): SessionBoxConfig {
  const home = homeDirOf(env);
  const devboxConfigPath =
    nonEmptyString(env.T4_SESSION_BOX_DEVBOX_CONFIG) ??
    NodePath.join(home, ".config", "t4", "devbox.json");
  const json = readDevboxSessionBoxesBlock(devboxConfigPath);

  const envProjectsRaw = env.T4_SESSION_BOX_PROJECTS;
  const hasEnvProjects = envProjectsRaw !== undefined && envProjectsRaw.trim().length > 0;
  const projects = hasEnvProjects
    ? parseProjectList(envProjectsRaw)
    : parseProjectList(json?.projects);

  const enabled =
    hasEnvProjects ||
    (json?.enabled !== false && projects.length > 0) ||
    nonEmptyString(env.T4_SESSION_BOX_MOCK_ENDPOINT) !== null;

  const relayProxyUrl =
    nonEmptyString(env.T4_SESSION_BOX_RELAY_PROXY) ?? nonEmptyString(json?.relayProxyUrl);
  const previewProxyUrl =
    nonEmptyString(env.T4_SESSION_BOX_PREVIEW_PROXY) ??
    nonEmptyString(json?.previewProxyUrl) ??
    derivePreviewProxyUrl(relayProxyUrl);
  const relayIp =
    nonEmptyString(env.T4_SESSION_BOX_RELAY_IP) ??
    nonEmptyString(json?.relayPrivateIp) ??
    nonEmptyString(json?.relayIp);
  const sgId =
    nonEmptyString(env.T4_SESSION_BOX_SG_ID) ??
    nonEmptyString(json?.sgId) ??
    nonEmptyString(json?.securityGroupId);
  const relayAz = nonEmptyString(env.T4_SESSION_BOX_RELAY_AZ) ?? nonEmptyString(json?.relayAz);
  const relayAzId =
    nonEmptyString(env.T4_SESSION_BOX_RELAY_AZ_ID) ?? nonEmptyString(json?.relayAzId);
  const idleMinutes = parseNonNegativeNumber(
    env.T4_SESSION_BOX_IDLE_MINUTES ?? json?.idleMinutes,
    DEFAULT_IDLE_MINUTES,
  );
  const deleteStoppedAfterHours = parseNonNegativeNumber(
    env.T4_SESSION_BOX_DELETE_STOPPED_HOURS ?? json?.deleteStoppedAfterHours,
    DEFAULT_DELETE_STOPPED_HOURS,
  );
  const snapshotRetentionDays = parsePositiveNumber(
    env.T4_SESSION_BOX_SNAPSHOT_RETENTION_DAYS ?? json?.snapshotRetentionDays,
    DEFAULT_SNAPSHOT_RETENTION_DAYS,
  );
  const maxRunning = Math.floor(
    parsePositiveNumber(env.T4_SESSION_BOX_MAX_RUNNING ?? json?.maxRunning, DEFAULT_MAX_RUNNING),
  );
  const maxSnapshotBytes = Math.floor(
    parsePositiveNumber(
      env.T4_SESSION_BOX_MAX_SNAPSHOT_BYTES ?? json?.maxSnapshotBytes,
      DEFAULT_MAX_SNAPSHOT_BYTES,
    ),
  );
  const rawPricing = nonEmptyString(json?.pricingMode);
  const pricingMode: SessionBoxPricingMode =
    rawPricing === "on-demand" ? "on-demand" : "spot-first";

  const ed25519KeyPath =
    nonEmptyString(env.T4_SESSION_BOX_ED25519_KEY) ??
    nonEmptyString(json?.ed25519KeyPath) ??
    NodePath.join(home, ".config", "t4", "session-box-ed25519.pem");
  const snapshotDir =
    nonEmptyString(env.T4_SESSION_BOX_SNAPSHOT_DIR) ??
    nonEmptyString(json?.snapshotDir) ??
    NodePath.join(home, ".cache", "t4-session-boxes", "snapshots");
  const activeIndexPath =
    nonEmptyString(env.T4_SESSION_BOX_ACTIVE_INDEX) ??
    nonEmptyString(json?.activeIndexPath) ??
    NodePath.join(home, ".cache", "t4-devbox", "session-boxes.active");
  const mockEndpoint =
    nonEmptyString(env.T4_SESSION_BOX_MOCK_ENDPOINT) ?? nonEmptyString(json?.mockEndpoint);
  const devboxBin =
    nonEmptyString(env.T4_SESSION_BOX_DEVBOX_BIN) ??
    nonEmptyString(json?.devboxBin) ??
    DEFAULT_DEVBOX_BIN;
  const worktreesDir = nonEmptyString(env.T3CODE_WORKTREES_DIR) ?? DEFAULT_WORKTREES_DIR;

  return {
    enabled: enabled && projects.length > 0,
    client: resolveClientName(env),
    projects,
    relayProxyUrl,
    previewProxyUrl,
    relayIp,
    sgId,
    relayAz,
    relayAzId,
    idleMinutes,
    deleteStoppedAfterHours,
    snapshotRetentionDays,
    maxRunning,
    maxSnapshotBytes,
    instanceType: nonEmptyString(json?.instanceType),
    pricingMode,
    ed25519KeyPath,
    snapshotDir,
    activeIndexPath,
    mockEndpoint,
    devboxBin,
    devPortRange: parseDevPortRange(
      env.T4_SESSION_PREVIEW_PORT_RANGE?.trim() || env.DEV_PORT_RANGE,
    ),
    mopePublicHost: nonEmptyString(env.MOPE_PUBLIC_HOST),
    worktreesDir,
  };
}

/**
 * Checks whether a project is opted in to Session Boxes.
 * Matches `*`, project id, project title, workspace root, or workspace root basename.
 */
export function isProjectOptedIn(
  config: SessionBoxConfig,
  project: {
    readonly id: string;
    readonly title?: string | null;
    readonly workspaceRoot?: string | null;
  },
): boolean {
  if (!config.enabled || config.projects.length === 0) return false;
  const normalizedRoot = project.workspaceRoot ? NodePath.resolve(project.workspaceRoot) : null;
  const basename = normalizedRoot ? NodePath.basename(normalizedRoot).toLowerCase() : null;
  const titleLower = project.title?.trim().toLowerCase() ?? null;
  const idLower = project.id.trim().toLowerCase();

  for (const entry of config.projects) {
    if (entry === "*") return true;
    const lowered = entry.toLowerCase();
    if (lowered === idLower) return true;
    if (titleLower !== null && lowered === titleLower) return true;
    if (basename !== null && lowered === basename) return true;
    if (normalizedRoot !== null && NodePath.resolve(entry) === normalizedRoot) return true;
  }
  return false;
}

export function publicKeyPathFor(privateKeyPath: string): string {
  return privateKeyPath.endsWith(".pem")
    ? `${privateKeyPath.slice(0, -4)}.pub`
    : `${privateKeyPath}.pub`;
}

function writeFileAtomically(filePath: string, content: string, mode: number): void {
  const dir = NodePath.dirname(filePath);
  NodeFS.mkdirSync(dir, { recursive: true });
  const tmpPath = `${filePath}.${process.pid}.${NodeCrypto.randomBytes(6).toString("hex")}.tmp`;
  NodeFS.writeFileSync(tmpPath, content, { mode });
  try {
    NodeFS.chmodSync(tmpPath, mode);
  } catch {
    // Best effort on filesystems without POSIX chmod.
  }
  NodeFS.renameSync(tmpPath, filePath);
}

/**
 * Loads `~/.config/t4/session-box-ed25519.pem` + `.pub`, auto-generating a fresh Ed25519 keypair
 * if missing (private key mode `0600`, public key mode `0644`).
 */
export function ensureSessionBoxKeyPair(privateKeyPath: string): SessionBoxKeyPair {
  const publicKeyPath = publicKeyPathFor(privateKeyPath);
  let privateKeyPem: string;
  let publicKeyPem: string;

  if (NodeFS.existsSync(privateKeyPath)) {
    privateKeyPem = NodeFS.readFileSync(privateKeyPath, "utf8");
    const privKey = NodeCrypto.createPrivateKey(privateKeyPem);
    if (NodeFS.existsSync(publicKeyPath)) {
      publicKeyPem = NodeFS.readFileSync(publicKeyPath, "utf8");
    } else {
      publicKeyPem = NodeCrypto.createPublicKey(privKey)
        .export({ type: "spki", format: "pem" })
        .toString();
      writeFileAtomically(publicKeyPath, publicKeyPem, 0o644);
    }
    return {
      privateKeyPath,
      publicKeyPath,
      privateKeyPem,
      publicKeyPem,
      publicKeyB64: Buffer.from(publicKeyPem, "utf8").toString("base64"),
      privateKey: privKey,
      publicKey: NodeCrypto.createPublicKey(publicKeyPem),
    };
  }

  const pair = NodeCrypto.generateKeyPairSync("ed25519", {
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  });
  privateKeyPem = pair.privateKey;
  publicKeyPem = pair.publicKey;
  writeFileAtomically(privateKeyPath, privateKeyPem, 0o600);
  writeFileAtomically(publicKeyPath, publicKeyPem, 0o644);

  return {
    privateKeyPath,
    publicKeyPath,
    privateKeyPem,
    publicKeyPem,
    publicKeyB64: Buffer.from(publicKeyPem, "utf8").toString("base64"),
    privateKey: NodeCrypto.createPrivateKey(privateKeyPem),
    publicKey: NodeCrypto.createPublicKey(publicKeyPem),
  };
}
