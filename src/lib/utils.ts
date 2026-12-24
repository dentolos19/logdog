export { cn } from "cn";

// Readers for JSON whose shape is not guaranteed, such as the results of older parses.

export function asRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

export function asArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

export function asString(value: unknown, fallback: string) {
  return typeof value === "string" ? value : fallback;
}
