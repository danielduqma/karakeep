import { TRPCError } from "@trpc/server";

import type { DB } from "@karakeep/db";
import type { xConnectionsTable } from "@karakeep/db/schema";
import { XBookmarkSyncQueue } from "@karakeep/shared-server";

import type { Actor, Authorized } from "../lib/actor";
import { actorUserId, assertOwnership, authorize } from "../lib/actor";
import { XConnectorRepo } from "./xConnector.repo";

type XConnection = typeof xConnectionsTable.$inferSelect;

export class XConnectorService {
  private repo: XConnectorRepo;

  constructor(db: DB) {
    this.repo = new XConnectorRepo(db);
  }

  async get(actor: Actor, id: string): Promise<Authorized<XConnection>> {
    const connection = await this.repo.get(id);
    if (!connection) {
      throw new TRPCError({
        code: "NOT_FOUND",
        message: "X connection not found",
      });
    }
    return authorize(connection, () =>
      assertOwnership(actor, connection.userId),
    );
  }

  async getAll(actor: Actor): Promise<XConnection[]> {
    return await this.repo.getAll(actorUserId(actor));
  }

  /**
   * Called from the OAuth callback route, outside of normal tRPC request
   * flow - the caller is responsible for having already verified the
   * session user matches the OAuth `state`.
   */
  async connectFromOAuth(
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
    return await this.repo.upsertFromOAuth(userId, input);
  }

  async disconnect(connection: Authorized<XConnection>): Promise<void> {
    const deleted = await this.repo.delete(connection.id);
    if (!deleted) {
      throw new TRPCError({ code: "NOT_FOUND" });
    }
  }

  async triggerSyncNow(connection: Authorized<XConnection>): Promise<void> {
    await XBookmarkSyncQueue.enqueue(
      { connectionId: connection.id },
      { groupId: connection.userId },
    );
  }
}
