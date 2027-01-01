/**
 * t4 fork (AI-845): how many Session Boxes a client has preview ports for, and which of their
 * routes the relay no longer has (it keeps them in memory, so a restart loses them all).
 */
import type { SessionBoxConfig } from "./sessionBoxConfig.ts";
import type { T4PreviewPortRow } from "./T4SessionBoxStore.ts";

export interface PreviewRoute {
  readonly port: number;
  readonly boxId: string;
  readonly targetHost: string;
}

export interface PreviewPortCapacity {
  readonly range: string;
  /** Each Session Box takes one pair. */
  readonly pairs: number;
}

/** Null for a client without previews. */
export function previewPortCapacity(
  cfg: Pick<SessionBoxConfig, "previewProxyUrl" | "devPortRange">,
): PreviewPortCapacity | null {
  if (cfg.previewProxyUrl === null || cfg.devPortRange === null) return null;
  const { lo, hi } = cfg.devPortRange;
  return { range: `${lo}-${hi}`, pairs: Math.floor((hi - lo + 1) / 2) };
}

export interface LostPreviewRoutes {
  readonly boxId: string;
  readonly privateIp: string;
  readonly ports: ReadonlyArray<number>;
}

/** The leased ports of running boxes that the relay does not send to that box's current address. */
export function findLostPreviewRoutes(
  leases: ReadonlyArray<T4PreviewPortRow>,
  privateIpByBox: ReadonlyMap<string, string>,
  routes: ReadonlyArray<PreviewRoute>,
): ReadonlyArray<LostPreviewRoutes> {
  const routeByPort = new Map(routes.map((route) => [route.port, route]));
  return leases.flatMap(({ boxId, portLo, portHi }) => {
    const privateIp = privateIpByBox.get(boxId);
    if (privateIp === undefined) return [];
    const ports = [portLo, portHi].filter((port) => {
      const route = routeByPort.get(port);
      return route?.boxId !== boxId || route.targetHost !== privateIp;
    });
    return ports.length > 0 ? [{ boxId, privateIp, ports }] : [];
  });
}
