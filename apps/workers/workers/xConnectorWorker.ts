import { and, eq, inArray } from "drizzle-orm";
import cron from "node-cron";

import type { ZXBookmarkSyncRequest } from "@karakeep/shared-server";
import { db } from "@karakeep/db";
import { xBookmarkImportsTable, xConnectionsTable } from "@karakeep/db/schema";
import {
  addLogFields,
  listXBookmarksPage,
  refreshAccessToken,
  XBookmarkSyncQueue,
} from "@karakeep/shared-server";
import serverConfig from "@karakeep/shared/config";
import logger from "@karakeep/shared/logger";
import { DequeuedJob, getQueueClient } from "@karakeep/shared/queueing";
import { BookmarkTypes } from "@karakeep/shared/types/bookmarks";

import { workerStatsCounter } from "../metrics";
import { buildImpersonatingTRPCClient } from "../trpc";
import { withWorkerEventLog, withWorkerTracing } from "../workerTracing";

type SyncRunResult = "success" | "failure";

/**
 * Deterministically maps a connection ID to a minute offset within the
 * 15-minute cron window (0-14), spreading connections out instead of
 * refreshing them all at once. Mirrors feedWorker.ts's hourly equivalent.
 */
function getConnectionMinuteOffset(connectionId: string): number {
  let hash = 0;
  for (let i = 0; i < connectionId.length; i++) {
    hash = (hash << 5) - hash + connectionId.charCodeAt(i);
    hash = hash & hash;
  }
  return Math.abs(hash) % 15;
}

export const XConnectorRefreshingWorker = cron.schedule(
  "*/15 * * * *",
  async () => {
    logger.info("[xConnector] Scheduling X bookmark sync jobs ...");
    try {
      const connections = await db.query.xConnectionsTable.findMany({
        columns: { id: true, userId: true },
        where: eq(xConnectionsTable.enabled, true),
      });

      const currentWindow = new Date();
      currentWindow.setSeconds(0, 0);
      const windowKey = currentWindow.toISOString();

      for (const connection of connections) {
        const idempotencyKey = `${connection.id}-${windowKey}`;
        const delayMs = getConnectionMinuteOffset(connection.id) * 60 * 1000;

        await XBookmarkSyncQueue.enqueue(
          { connectionId: connection.id },
          {
            idempotencyKey,
            groupId: connection.userId,
            delayMs,
          },
        );
      }
    } catch (error) {
      logger.error(`[xConnector] Error scheduling sync jobs: ${error}`);
    }
  },
  {
    runOnInit: false,
    scheduled: false,
  },
);

export class XConnectorWorker {
  static async build() {
    logger.info("Starting X connector worker ...");
    const worker = (await getQueueClient())!.createRunner<
      ZXBookmarkSyncRequest,
      SyncRunResult
    >(
      XBookmarkSyncQueue,
      {
        run: withWorkerTracing(
          "xConnectorWorker.run",
          withWorkerEventLog("xConnectorWorker.run", run),
        ),
        onComplete: async (job, result) => {
          workerStatsCounter.labels("x_connector", "completed").inc();
          if (job.data) {
            await db
              .update(xConnectionsTable)
              .set({ lastSyncStatus: result, lastSyncedAt: new Date() })
              .where(eq(xConnectionsTable.id, job.data.connectionId));
          }
        },
        onError: async (job) => {
          workerStatsCounter.labels("x_connector", "failed").inc();
          if (job.numRetriesLeft == 0) {
            workerStatsCounter.labels("x_connector", "failed_permanent").inc();
          }
          logger.error(
            `[xConnector][${job.id}] X sync job failed: ${job.error}\n${job.error.stack}`,
          );
          if (job.data) {
            await db
              .update(xConnectionsTable)
              .set({ lastSyncStatus: "failure", lastSyncedAt: new Date() })
              .where(eq(xConnectionsTable.id, job.data.connectionId));
          }
        },
      },
      {
        concurrency: 1,
        pollIntervalMs: 1000,
        timeoutSecs: 60,
      },
    );

    return worker;
  }
}

async function run(
  req: DequeuedJob<ZXBookmarkSyncRequest>,
): Promise<SyncRunResult> {
  const jobId = req.id;
  addLogFields<"xConnectorWorker.run">({
    "x.connection_id": req.data.connectionId,
  });

  const connection = await db.query.xConnectionsTable.findFirst({
    where: eq(xConnectionsTable.id, req.data.connectionId),
  });
  if (!connection || !connection.enabled) {
    logger.info(
      `[xConnector][${jobId}] Connection ${req.data.connectionId} not found or disabled, skipping.`,
    );
    return "success";
  }
  addLogFields<"xConnectorWorker.run">({ "user.id": connection.userId });

  let accessToken = connection.accessToken;
  // Refresh proactively if the token is expired or about to expire.
  if (connection.accessTokenExpiresAt.getTime() < Date.now() + 60_000) {
    try {
      const refreshed = await refreshAccessToken({
        clientId: serverConfig.x.clientId!,
        clientSecret: serverConfig.x.clientSecret!,
        refreshToken: connection.refreshToken,
      });
      accessToken = refreshed.accessToken;
      await db
        .update(xConnectionsTable)
        .set({
          accessToken: refreshed.accessToken,
          refreshToken: refreshed.refreshToken,
          accessTokenExpiresAt: refreshed.expiresAt,
        })
        .where(eq(xConnectionsTable.id, connection.id));
    } catch (error) {
      logger.error(
        `[xConnector][${jobId}] Failed to refresh X access token for connection ${connection.id}: ${error}`,
      );
      return "failure";
    }
  }

  let entries;
  try {
    ({ entries } = await listXBookmarksPage({
      accessToken,
      xUserId: connection.xUserId,
    }));
  } catch (error) {
    logger.warn(
      `[xConnector][${jobId}] Failed to list X bookmarks for connection ${connection.id}: ${error}`,
    );
    return "failure";
  }

  addLogFields<"xConnectorWorker.run">({ "x.items_found": entries.length });
  if (entries.length === 0) {
    logger.info(`[xConnector][${jobId}] No bookmarks found on X.`);
    return "success";
  }

  const existingEntries = await db.query.xBookmarkImportsTable.findMany({
    where: and(
      eq(xBookmarkImportsTable.connectionId, connection.id),
      inArray(
        xBookmarkImportsTable.entryId,
        entries.map((e) => e.id),
      ),
    ),
  });

  const newEntries = entries.filter(
    (e) => !existingEntries.some((existing) => existing.entryId === e.id),
  );
  addLogFields<"xConnectorWorker.run">({ "x.items_new": newEntries.length });

  if (newEntries.length === 0) {
    logger.info(
      `[xConnector][${jobId}] No new bookmarks found for connection ${connection.id}.`,
    );
    return "success";
  }

  const trpcClient = await buildImpersonatingTRPCClient(connection.userId);

  const createdBookmarks = await Promise.allSettled(
    newEntries.map((entry) =>
      trpcClient.bookmarks.createBookmark({
        type: BookmarkTypes.LINK,
        url: `https://x.com/${entry.authorUsername ?? "i"}/status/${entry.id}`,
        title: entry.text.slice(0, 250),
        source: "x",
      }),
    ),
  );
  const failures = createdBookmarks.flatMap((b, idx) =>
    b.status === "rejected"
      ? [{ entry: newEntries[idx], reason: b.reason }]
      : [],
  );
  const createdCount = createdBookmarks.length - failures.length;
  addLogFields<"xConnectorWorker.run">({
    "x.bookmarks_created": createdCount,
    "x.bookmarks_failed": failures.length,
  });

  if (failures.length > 0) {
    logger.warn(
      `[xConnector][${jobId}] Failed to create ${failures.length}/${newEntries.length} bookmarks from X for connection ${connection.id}.`,
    );
  }

  // It's ok if this is not transactional, as the entries will get linked in
  // the next sync iteration.
  await db
    .insert(xBookmarkImportsTable)
    .values(
      newEntries.map((entry, idx) => {
        const b = createdBookmarks[idx];
        return {
          entryId: entry.id,
          connectionId: connection.id,
          bookmarkId: b.status === "fulfilled" ? b.value.id : null,
        };
      }),
    )
    .onConflictDoNothing();

  logger.info(
    `[xConnector][${jobId}] Imported ${newEntries.length} X bookmarks for connection ${connection.id}; created ${createdCount}${failures.length > 0 ? `, failed to create ${failures.length}` : ""}.`,
  );

  return "success";
}
