import { z } from "zod";

/** What the AI sends to `render_widget`, checked on the server and again before the chat draws it. */
export const widgetSchema = z.discriminatedUnion("type", [
  z.object({
    type: z.literal("data_table"),
    columns: z.array(z.string()).min(1),
    rows: z.array(z.array(z.unknown())),
    title: z.string().optional(),
  }),
  z.object({
    type: z.literal("chart"),
    chart_type: z.enum(["bar", "line", "pie"]),
    data: z.array(z.record(z.string(), z.unknown())).min(1),
    x_key: z.string(),
    y_key: z.string(),
    title: z.string().optional(),
  }),
  z.object({
    type: z.literal("stats"),
    stats: z
      .array(
        z.object({
          label: z.string(),
          value: z.union([z.string(), z.number()]),
          description: z.string().optional(),
        }),
      )
      .min(1),
  }),
]);

export type Widget = z.infer<typeof widgetSchema>;

/** Reads the widget from a saved or streamed `render_widget` call, or `null` while it is incomplete or invalid. */
export function parseWidget(part: { arguments: string; input?: unknown }): Widget | null {
  let input = part.input;
  if (input === undefined) {
    try {
      input = JSON.parse(part.arguments);
    } catch {
      return null;
    }
  }
  const result = widgetSchema.safeParse(input);
  return result.success ? result.data : null;
}

/** A value as CSV text that a spreadsheet does not run as a formula. */
export function toCsvValue(value: unknown) {
  let text = value === null || value === undefined ? "" : String(value);
  if (/^[=+\-@\t\r]/.test(text) && Number.isNaN(Number(text))) text = `'${text}`;
  return /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
}
