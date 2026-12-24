import { expect, test } from "bun:test";

import { authSearchSchema, toReturnPath } from "#/routes/(public)/auth/-components/return-path";

test("a page of the app is kept with its search", () => {
  expect(toReturnPath("/logs/abc?tab=chat")).toBe("/logs/abc?tab=chat");
  expect(toReturnPath("/dashboard")).toBe("/dashboard");
});

test("anything that leads elsewhere is dropped", () => {
  for (const value of [
    "https://evil.example/logs",
    "//evil.example/logs",
    "/\\evil.example/logs",
    "javascript:alert(1)",
    "/logs/../auth",
    "/logsmith",
    "/api/logs",
    "",
    7,
    undefined,
  ]) {
    expect(toReturnPath(value)).toBeUndefined();
  }
});

test("a broken search never breaks the sign-in page", () => {
  expect(authSearchSchema.parse({ ended: "maybe", from: ["x"] })).toEqual({ ended: undefined, from: undefined });
  expect(authSearchSchema.parse({})).toEqual({});
});
