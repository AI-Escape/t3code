import { describe, expect, it } from "vite-plus/test";

import { findLostPreviewRoutes, previewPortCapacity } from "./sessionBoxPreviewPorts.ts";

describe("session box preview ports", () => {
  it("counts one pair per box, and none without a relay or a range", () => {
    const previewProxyUrl = "http://t4-relay-link-usa-rs:7052";
    expect(
      previewPortCapacity({ previewProxyUrl, devPortRange: { lo: 12000, hi: 12599 } }),
    ).toEqual({ range: "12000-12599", pairs: 300 });
    expect(
      previewPortCapacity({ previewProxyUrl, devPortRange: { lo: 12000, hi: 12002 } })?.pairs,
    ).toBe(1);
    expect(previewPortCapacity({ previewProxyUrl, devPortRange: null })).toBeNull();
    expect(
      previewPortCapacity({ previewProxyUrl: null, devPortRange: { lo: 12000, hi: 12599 } }),
    ).toBeNull();
  });

  it("names the ports that are missing, or that lead to another box or an old address", () => {
    const lease = (boxId: string, portLo: number) => ({
      boxId,
      portLo,
      portHi: portLo + 1,
      threadId: `t-${boxId}`,
      privateIp: "127.0.0.1",
      leasedAt: "2027-01-01T17:00:00.000Z",
    });
    const route = (port: number, boxId: string, targetHost: string) => ({
      port,
      boxId,
      targetHost,
    });
    expect(
      findLostPreviewRoutes(
        [lease("fine", 12000), lease("half", 12002), lease("moved", 12004), lease("asleep", 12006)],
        new Map([
          ["fine", "172.31.0.1"],
          ["half", "172.31.0.2"],
          ["moved", "172.31.0.3"],
        ]),
        [
          route(12000, "fine", "172.31.0.1"),
          route(12001, "fine", "172.31.0.1"),
          route(12002, "half", "172.31.0.2"),
          route(12003, "somebody-else", "172.31.0.2"),
          route(12004, "moved", "172.31.0.9"),
        ],
      ),
    ).toEqual([
      { boxId: "half", privateIp: "172.31.0.2", ports: [12003] },
      { boxId: "moved", privateIp: "172.31.0.3", ports: [12004, 12005] },
    ]);
  });
});
