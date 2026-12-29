// oxlint-disable effecttsgo/node-builtin-import -- Ed25519 signing/verification via node:crypto per session-box-contract.md §1.
/**
 * t4 fork (AI-770): Short-lived Ed25519 signed Bearer JWTs for `t4-session-agent` (`:7051`).
 * Format: `<payloadB64Url>.<sigB64Url>`
 * Payload: `{"sub":"<client>","box":"<boxId>","iat":<unixSec>,"exp":<unixSec+60>,"jti":"<16hex>"}`
 */
import * as NodeCrypto from "node:crypto";

import * as DateTime from "effect/DateTime";

export interface SessionBoxTokenPayload {
  readonly sub: string;
  readonly box: string;
  readonly iat: number;
  readonly exp: number;
  readonly jti: string;
}

export interface SignSessionBoxTokenInput {
  readonly client: string;
  readonly boxId: string;
  readonly privateKey: NodeCrypto.KeyLike;
  readonly nowSec?: number;
  readonly ttlSec?: number;
  readonly jti?: string;
}

export type VerifySessionBoxTokenResult =
  | { readonly ok: true; readonly payload: SessionBoxTokenPayload }
  | { readonly ok: false; readonly reason: string };

const DEFAULT_TTL_SEC = 60;
const MAX_TTL_SEC = 120;
const EXP_CLOCK_SKEW_SEC = 10;
const IAT_CLOCK_SKEW_SEC = 30;

export function signSessionBoxToken(input: SignSessionBoxTokenInput): string {
  const iat = Math.floor(input.nowSec ?? DateTime.toEpochMillis(DateTime.nowUnsafe()) / 1000);
  const ttl = Math.max(1, Math.min(MAX_TTL_SEC, Math.floor(input.ttlSec ?? DEFAULT_TTL_SEC)));
  const exp = iat + ttl;
  const jti = input.jti ?? NodeCrypto.randomBytes(8).toString("hex");
  const payload: SessionBoxTokenPayload = {
    sub: input.client,
    box: input.boxId,
    iat,
    exp,
    jti,
  };
  const payloadB64Url = Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
  const sigB64Url = NodeCrypto.sign(
    null,
    Buffer.from(payloadB64Url, "ascii"),
    input.privateKey,
  ).toString("base64url");
  return `${payloadB64Url}.${sigB64Url}`;
}

export function verifySessionBoxToken(
  token: string,
  expected: {
    readonly client: string;
    readonly boxId: string;
    readonly publicKey: NodeCrypto.KeyLike;
    readonly nowSec?: number;
  },
): VerifySessionBoxTokenResult {
  const parts = token.split(".");
  if (parts.length !== 2 || !parts[0] || !parts[1]) {
    return { ok: false, reason: "malformed_token" };
  }
  const [payloadB64Url, sigB64Url] = parts;
  let signatureValid = false;
  try {
    signatureValid = NodeCrypto.verify(
      null,
      Buffer.from(payloadB64Url, "ascii"),
      expected.publicKey,
      Buffer.from(sigB64Url, "base64url"),
    );
  } catch {
    return { ok: false, reason: "signature_error" };
  }
  if (!signatureValid) {
    return { ok: false, reason: "invalid_signature" };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(payloadB64Url, "base64url").toString("utf8"));
  } catch {
    return { ok: false, reason: "invalid_payload_json" };
  }
  if (typeof parsed !== "object" || parsed === null) {
    return { ok: false, reason: "invalid_payload_object" };
  }
  const record = parsed as Record<string, unknown>;
  const sub = record.sub;
  const box = record.box;
  const iat = record.iat;
  const exp = record.exp;
  const jti = record.jti;
  if (
    typeof sub !== "string" ||
    typeof box !== "string" ||
    typeof iat !== "number" ||
    !Number.isFinite(iat) ||
    typeof exp !== "number" ||
    !Number.isFinite(exp) ||
    typeof jti !== "string" ||
    jti.length === 0
  ) {
    return { ok: false, reason: "missing_claims" };
  }
  if (sub !== expected.client) {
    return { ok: false, reason: "client_mismatch" };
  }
  if (box !== expected.boxId) {
    return { ok: false, reason: "box_mismatch" };
  }
  const now = Math.floor(expected.nowSec ?? DateTime.toEpochMillis(DateTime.nowUnsafe()) / 1000);
  if (exp < now - EXP_CLOCK_SKEW_SEC) {
    return { ok: false, reason: "token_expired" };
  }
  if (exp - iat > MAX_TTL_SEC) {
    return { ok: false, reason: "ttl_exceeded" };
  }
  if (iat > now + IAT_CLOCK_SKEW_SEC) {
    return { ok: false, reason: "issued_in_future" };
  }
  return { ok: true, payload: { sub, box, iat, exp, jti } };
}
