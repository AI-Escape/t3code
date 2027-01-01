/**
 * t4 fork (AI-769, AI-819): which `~/artifacts` files travel between a Session Box and mserv. The
 * same rule lists, copies and restores them: t4-ui serves this folder on `/dl/`, so names that look
 * like credentials, dot files, `.git` and `node_modules` stay where they are.
 */
// Parity with t4-session-agent's fs-ops.ts (`isSecretShapedPath`) + secrets-store.ts (`safeUnpackArchive`).
const ARTIFACT_SECRET_NAME_RE =
  /(^|\.)env($|\.)|\.(pem|key|p12|pfx|jks|keystore|gpg|asc|ovpn|kdbx)$|^id_(rsa|dsa|ecdsa|ed25519)|token|secret|credential|passw(or)?d|private[._-]?key/i;

const ARTIFACT_EXCLUDED_DIR_SEGMENTS: ReadonlySet<string> = new Set([
  ".ssh",
  ".aws",
  ".gnupg",
  "t4-secrets",
  "secrets",
  "credentials",
  "node_modules",
  ".git",
]);

export function isUnsafeArtifactSegment(seg: string): boolean {
  const trimmed = seg.trim();
  return (
    !trimmed ||
    seg === "." ||
    seg === ".." ||
    seg.startsWith(".") ||
    trimmed.startsWith(".") ||
    /[\0\r\n]/.test(seg)
  );
}

export function isExcludedArtifactDir(seg: string, prevSeg: string | undefined): boolean {
  const trimmedLower = seg.trim().toLowerCase();
  const rawLower = seg.toLowerCase();
  if (
    ARTIFACT_EXCLUDED_DIR_SEGMENTS.has(trimmedLower) ||
    ARTIFACT_EXCLUDED_DIR_SEGMENTS.has(rawLower)
  ) {
    return true;
  }
  if ((trimmedLower === "plaud" || rawLower === "plaud") && prevSeg !== undefined) {
    const prevLower = prevSeg.toLowerCase();
    return prevLower === "private" || prevSeg.trim().toLowerCase() === "private";
  }
  return false;
}

function isSecretShapedArtifactPath(relPath: string): boolean {
  if (!relPath || /[\0\r\n]/.test(relPath)) return true;
  const normalized = relPath.replaceAll("\\", "/").replace(/^\.\//, "").replace(/\/+$/, "");
  if (!normalized || normalized.startsWith("/")) return true;
  const segments = normalized.split("/").filter(Boolean);
  if (segments.length === 0) return true;

  for (let i = 0; i < segments.length; i += 1) {
    const seg = segments[i]!;
    if (isUnsafeArtifactSegment(seg)) return true;
    const prev = i > 0 ? segments[i - 1] : undefined;
    if (i < segments.length - 1 && isExcludedArtifactDir(seg, prev)) return true;
    if (
      i === segments.length - 1 &&
      prev !== undefined &&
      (seg.trim().toLowerCase() === "plaud" || seg.toLowerCase() === "plaud") &&
      (prev.toLowerCase() === "private" || prev.trim().toLowerCase() === "private")
    ) {
      return true;
    }
  }

  const base = segments.at(-1) ?? "";
  const baseTrimmed = base.trim();
  return (
    !baseTrimmed ||
    base === ".env" ||
    baseTrimmed === ".env" ||
    ARTIFACT_SECRET_NAME_RE.test(base) ||
    ARTIFACT_SECRET_NAME_RE.test(baseTrimmed)
  );
}

/** The path itself when it names a file that may be copied, else null. */
export function normalizeSafeArtifactRelPath(relPath: string): string | null {
  return relPath.startsWith("/") ||
    relPath.endsWith("/") ||
    relPath.includes("//") ||
    isSecretShapedArtifactPath(relPath)
    ? null
    : relPath;
}
