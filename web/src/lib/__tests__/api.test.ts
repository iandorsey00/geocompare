import { afterEach, describe, expect, it, vi } from "vitest";
import { GeoCompareApi } from "../api";

const api = new GeoCompareApi({ baseUrl: "/api/", georesolveBaseUrl: "/georesolve-api/" });

afterEach(() => vi.unstubAllGlobals());

describe("GeoCompare API routes", () => {
  it("encodes a geography query on the same-origin GeoCompare route", async () => {
    const result = { query: "San Francisco, CA", count: 0, results: [] };
    const fetchMock = vi.fn().mockResolvedValue(Response.json(result));
    vi.stubGlobal("fetch", fetchMock);

    expect(await api.search({ q: result.query, n: 5 })).toEqual(result);
    expect(fetchMock).toHaveBeenCalledWith(
      "/api/search?q=San+Francisco%2C+CA&n=5",
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    );
  });

  it("keeps the optional GeoResolve route separate from core search", async () => {
    const fetchMock = vi.fn().mockResolvedValue(Response.json({}));
    vi.stubGlobal("fetch", fetchMock);

    await api.georesolve("38.9, -77.0");
    expect(fetchMock.mock.calls[0][0]).toBe("/georesolve-api/resolve?query=38.9%2C+-77.0");
  });

  it("preserves actionable errors returned by the backend", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(
      Response.json({ detail: "Geography not found." }, { status: 404 }),
    ));

    await expect(api.profile("Unknown place")).rejects.toThrow("Geography not found.");
  });
});
