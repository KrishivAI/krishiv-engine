// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import { available, connect } from "../src/platform/index.js";
import { KrishivError } from "../src/errors.js";

describe("krishiv/platform stub", () => {
  it("is not available and connect fails with a KrishivError", () => {
    expect(available).toBe(false);
    expect(() => connect({ url: "https://x" })).toThrow(KrishivError);
  });
});
