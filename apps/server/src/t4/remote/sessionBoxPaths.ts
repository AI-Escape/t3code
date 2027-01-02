// oxlint-disable effecttsgo/node-builtin-import -- pure path rules.
/** t4 fork (AI-769, AI-770): which paths a Session Box may name when it sends a file. */
import * as NodePath from "node:path";

export const SECRET_NAME_RE =
  /(?:^|\/)(?:\.env(?:\..+)?|auth\.json|\.?credentials(?:[._-].*)?|.*\.pem|.*\.key|id_rsa.*|id_ed25519.*|.*secret.*|.*password.*|(?:oauth|access|refresh)[._-]?token.*|token|.*\.token|.*token.*\.(?:json|txt))$/i;

/** The path without `..`, null bytes or a leading slash, or null when it is not inside its folder. */
export function normalizeSafeRelPath(relPath: string): string | null {
  if (!relPath || relPath.includes("\0") || relPath.startsWith("/") || relPath.startsWith("\\")) {
    return null;
  }
  const normalized = NodePath.posix.normalize(relPath.replaceAll("\\", "/"));
  if (
    normalized === "." ||
    normalized === ".." ||
    normalized.startsWith("../") ||
    normalized.startsWith("/")
  ) {
    return null;
  }
  return normalized;
}
