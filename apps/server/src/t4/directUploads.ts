// @effect-diagnostics processEnvInEffect:off -- t4 settings come from the client container's env.
// t4 fork: in t4 containers, host Tailscale Serve proxies over Docker's bridge (RFC1918),
// so upstream's isDirectRouteRequest rejects >50 MB uploads even though no tunnel sits in front.
// Requests carrying `cf-ray` (Cloudflare Tunnel) still follow the 50 MB tunnel cap.
import type * as HttpServerRequest from "effect/http/HttpServerRequest";

import { isDirectRouteRequest } from "../auth/utils.ts";

export function isT4DirectProxyEnv(env: NodeJS.ProcessEnv = process.env): boolean {
  return Boolean(env.T4_SERVER_CONFIG?.trim() || env.T4_FRAME_ANCESTORS?.trim());
}

export function isDirectUploadRequest(
  request: HttpServerRequest.HttpServerRequest,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (isDirectRouteRequest(request)) return true;
  return isT4DirectProxyEnv(env) && request.headers["cf-ray"] === undefined;
}
