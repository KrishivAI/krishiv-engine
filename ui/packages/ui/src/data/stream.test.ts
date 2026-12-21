// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import { MAX_SAMPLES, POLL_MS, WINDOW_MS, pushSample, sparkLines, streamHref, streamRef, type Sample } from "./stream";

describe("streamRef", () => {
  it("uses the name when the stream has one", () => {
    expect(streamRef({ stream_id: "s-1", name: "orders" })).toBe("orders");
  });
  it("falls back to the id for a missing, null or blank name", () => {
    expect(streamRef({ stream_id: "s-1" })).toBe("s-1");
    expect(streamRef({ stream_id: "s-1", name: null })).toBe("s-1");
    expect(streamRef({ stream_id: "s-1", name: "  " })).toBe("s-1");
  });
  it("links with the segment encoded once", () => {
    expect(streamHref({ stream_id: "s-1", name: "a/b c" })).toBe("#/streams/a%2Fb%20c");
    expect(streamHref({ stream_id: "s-1" })).toBe("#/streams/s-1");
  });
});

describe("pushSample", () => {
  it("appends without changing its input", () => {
    const before: Sample[] = [{ at: 0, value: 1 }];
    const after = pushSample(before, POLL_MS, 2);
    expect(after).toEqual([
      { at: 0, value: 1 },
      { at: POLL_MS, value: 2 },
    ]);
    expect(before).toHaveLength(1);
  });
  it("keeps ten minutes and drops what is older", () => {
    let s: Sample[] = [];
    for (let at = 0; at <= 2 * WINDOW_MS; at += POLL_MS) s = pushSample(s, at, at);
    expect(s[s.length - 1].at).toBe(2 * WINDOW_MS);
    expect(s[0].at).toBeGreaterThan(WINDOW_MS);
    expect(s).toHaveLength(WINDOW_MS / POLL_MS);
  });
  it("records a missing or non-finite value as a gap", () => {
    const s = pushSample(pushSample(pushSample([], 0, undefined), 1, null), 2, Number.NaN);
    expect(s.map((x) => x.value)).toEqual([null, null, null]);
  });
  it("drops samples at or after a time that steps back", () => {
    const s = pushSample(pushSample(pushSample([], 10, 1), 20, 2), 15, 3);
    expect(s).toEqual([
      { at: 10, value: 1 },
      { at: 15, value: 3 },
    ]);
  });
  it("caps the count when polls come faster than planned", () => {
    let s: Sample[] = [];
    for (let at = 1; at <= 10 * MAX_SAMPLES; at += 1) s = pushSample(s, at, 1);
    expect(s).toHaveLength(MAX_SAMPLES);
  });
});

describe("sparkLines", () => {
  it("draws nothing for fewer than two samples", () => {
    expect(sparkLines([])).toEqual([]);
    expect(sparkLines([{ at: 0, value: 5 }])).toEqual([]);
  });
  it("spans the box by time and scales to the largest value", () => {
    const lines = sparkLines(
      [
        { at: 0, value: 0 },
        { at: 5, value: 10 },
        { at: 10, value: 5 },
      ],
      100,
      24,
    );
    expect(lines).toEqual(["0.0,22.0 50.0,2.0 100.0,12.0"]);
  });
  it("breaks the line at a gap and keeps a lone value visible", () => {
    const lines = sparkLines(
      [
        { at: 0, value: 1 },
        { at: 1, value: 1 },
        { at: 2, value: null },
        { at: 3, value: 1 },
      ],
      30,
      24,
    );
    expect(lines).toHaveLength(2);
    expect(lines[1]).toBe("30.0,2.0 30.0,2.0");
  });
  it("treats an all-zero or negative series as flat on the baseline", () => {
    expect(
      sparkLines([
        { at: 0, value: 0 },
        { at: 1, value: -3 },
      ]),
    ).toEqual(["0.0,22.0 96.0,22.0"]);
  });
});
