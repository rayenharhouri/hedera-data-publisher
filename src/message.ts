import { z } from "zod";

export const DatasetPublishedMessageSchema = z.object({
  v: z.literal(1),
  event: z.literal("DATASET_PUBLISHED"),
  datasetId: z.string().uuid(),
  version: z.string(),
  source: z.object({
    type: z.enum(["CSV", "SQL"]),
    name: z.string().optional(),
    queryHash: z.string().optional(),
    db: z.string().optional()
  }),
  hash: z.object({
    algo: z.literal("SHA-256"),
    value: z.string()
  }),
  schemaHash: z.string(),
  storageRef: z.string(),
  rows: z.number().int().nonnegative(),
  columns: z.number().int().nonnegative(),
  publisher: z.string(),
  ts: z.number().int().nonnegative()
});

export type DatasetPublishedMessage = z.infer<
  typeof DatasetPublishedMessageSchema
>;

export function validateDatasetPublishedMessage(
  message: unknown
): DatasetPublishedMessage {
  const parsed = DatasetPublishedMessageSchema.safeParse(message);
  if (!parsed.success) {
    const details = parsed.error.errors
      .map((issue) => `${issue.path.join(".")}: ${issue.message}`)
      .join("; ");
    throw new Error(`Invalid dataset message: ${details}`);
  }
  return parsed.data;
}
