import type * as HttpServerRequest from "effect/http/HttpServerRequest";
import { describe, expect, it } from "vite-plus/test";

import { isDirectUploadRequest, isT4DirectProxyEnv } from "./directUploads.ts";

const makeRequest = (headers: Record<string, string>, remoteAddress = "172.18.0.1") =>
  ({
    headers,
    remoteAddress,
  }) as unknown as HttpServerRequest.HttpServerRequest;

describe("directUploads", () => {
  it("recognizes t4 container proxy environment variables", () => {
    expect(isT4DirectProxyEnv({})).toBe(false);
    expect(isT4DirectProxyEnv({ T4_SERVER_CONFIG: "/etc/t4/server.json" })).toBe(true);
    expect(isT4DirectProxyEnv({ T4_FRAME_ANCESTORS: "https://t4.example" })).toBe(true);
  });

  it("allows 5 GiB direct uploads over Docker bridge in t4 containers unless cf-ray is present", () => {
    const bridgeReq = makeRequest({
      host: "t3.example.ts.net",
      "x-forwarded-for": "100.64.0.5",
      "x-forwarded-proto": "https",
    });
    expect(isDirectUploadRequest(bridgeReq, {})).toBe(false);
    expect(isDirectUploadRequest(bridgeReq, { T4_SERVER_CONFIG: "/etc/t4/server.json" })).toBe(
      true,
    );

    const cloudflareReq = makeRequest({
      host: "t3.example.com",
      "cf-ray": "9abc123-SJC",
      "x-forwarded-for": "198.51.100.2",
    });
    expect(isDirectUploadRequest(cloudflareReq, { T4_SERVER_CONFIG: "/etc/t4/server.json" })).toBe(
      false,
    );
  });
});
