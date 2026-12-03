import { z } from "zod";

// Deliberately excludes accessToken/refreshToken - never sent to the client.
export const zXConnectionSchema = z.object({
  id: z.string(),
  handle: z.string(),
  enabled: z.boolean(),
  lastSyncedAt: z.date().nullable(),
  lastSyncStatus: z.enum(["success", "failure", "pending"]).nullable(),
  createdAt: z.date(),
});

export type ZXConnection = z.infer<typeof zXConnectionSchema>;
