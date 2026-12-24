import { z } from "zod";

const ORIGIN = "http://logdog.invalid";

/** Keeps a path of the signed-in app and drops anything else, so a crafted link cannot send a visitor elsewhere. */
export function toReturnPath(value: unknown) {
  if (typeof value !== "string" || !URL.canParse(value, ORIGIN)) return undefined;
  const url = new URL(value, ORIGIN);
  if (url.origin !== ORIGIN || !/^\/(dashboard|logs)(\/|$)/.test(url.pathname)) return undefined;
  return `${url.pathname}${url.search}`;
}

/** What the auth pages need to know about the page that sent the visitor to them. */
export const authSearchSchema = z.object({
  ended: z.literal(true).optional().catch(undefined),
  from: z.unknown().transform(toReturnPath).optional(),
});
