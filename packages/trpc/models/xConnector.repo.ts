import { eq } from "drizzle-orm";

import type { DB } from "@karakeep/db";
import { xConnectionsTable } from "@karakeep/db/schema";

type XConnection = typeof xConnectionsTable.$inferSelect;

export class XConnectorRepo {
  constructor(private db: DB) {}

  async get(id: string): Promise<XConnection | null> {
    const connection = await this.db.query.xConnectionsTable.findFirst({
      where: eq(xConnectionsTable.id, id),
    });
    return connection ?? null;
  }

  async getAll(userId: string): Promise<XConnection[]> {
    return await this.db.query.xConnectionsTable.findMany({
      where: eq(xConnectionsTable.userId, userId),
    });
  }

  async upsertFromOAuth(
    userId: string,
    input: {
      xUserId: string;
      handle: string;
      accessToken: string;
      refreshToken: string;
      accessTokenExpiresAt: Date;
      scope: string;
    },
  ): Promise<XConnection> {
    const existing = await this.db.query.xConnectionsTable.findFirst({
      where: eq(xConnectionsTable.xUserId, input.xUserId),
    });
    if (existing) {
      const [updated] = await this.db
        .update(xConnectionsTable)
        .set({
          handle: input.handle,
          accessToken: input.accessToken,
          refreshToken: input.refreshToken,
          accessTokenExpiresAt: input.accessTokenExpiresAt,
          scope: input.scope,
          enabled: true,
        })
        .where(eq(xConnectionsTable.id, existing.id))
        .returning();
      return updated;
    }
    const [created] = await this.db
      .insert(xConnectionsTable)
      .values({
        userId,
        xUserId: input.xUserId,
        handle: input.handle,
        accessToken: input.accessToken,
        refreshToken: input.refreshToken,
        accessTokenExpiresAt: input.accessTokenExpiresAt,
        scope: input.scope,
      })
      .returning();
    return created;
  }

  async updateTokens(
    id: string,
    input: {
      accessToken: string;
      refreshToken: string;
      accessTokenExpiresAt: Date;
    },
  ): Promise<void> {
    await this.db
      .update(xConnectionsTable)
      .set(input)
      .where(eq(xConnectionsTable.id, id));
  }

  async updateSyncStatus(
    id: string,
    status: "success" | "failure",
  ): Promise<void> {
    await this.db
      .update(xConnectionsTable)
      .set({ lastSyncedAt: new Date(), lastSyncStatus: status })
      .where(eq(xConnectionsTable.id, id));
  }

  async delete(id: string): Promise<boolean> {
    const res = await this.db
      .delete(xConnectionsTable)
      .where(eq(xConnectionsTable.id, id));
    return res.changes > 0;
  }
}
