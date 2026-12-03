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

// Caps a single job run at 20 pages (up to 2,000 bookmarks) so one huge
// backfill can't monopolize the worker's single concurrency slot or blow
// past X's rate limit (180 reads/15min) in one go; backfillCursor carries
// the pagination token forward to the next run when this is hit.
const MAX_PAGES_PER_RUN = 20;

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

  const trpcClient = await buildImpersonatingTRPCClient(connection.userId);

  // Resumes a backfill that was cut short by MAX_PAGES_PER_RUN below, or
  // starts fresh (newest first) when there's nothing to resume.
  let paginationToken = connection.backfillCursor ?? undefined;
  let caughtUp = false;
  let pagesFetched = 0;
  let totalNew = 0;
  let totalCreated = 0;
  let totalFailed = 0;

  for (; pagesFetched < MAX_PAGES_PER_RUN; pagesFetched++) {
    let entries, nextToken;
    try {
      ({ entries, nextToken } = await listXBookmarksPage({
        accessToken,
        xUserId: connection.xUserId,
        paginationToken,
      }));
    } catch (error) {
      logger.warn(
        `[xConnector][${jobId}] Failed to list X bookmarks for connection ${connection.id} (page ${pagesFetched + 1}): ${error}`,
      );
      return "failure";
    }

    if (entries.length === 0) {
      caughtUp = true;
      break;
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

    if (newEntries.length > 0) {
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
      if (failures.length > 0) {
        logger.warn(
          `[xConnector][${jobId}] Failed to create ${failures.length}/${newEntries.length} bookmarks from X for connection ${connection.id} (page ${pagesFetched + 1}).`,
        );
      }

      // It's ok if this is not transactional, as the entries will get
      // linked in the next sync iteration.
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

      totalNew += newEntries.length;
      totalCreated += createdBookmarks.length - failures.length;
      totalFailed += failures.length;
    }

    if (!nextToken) {
      caughtUp = true;
      break;
    }
    if (newEntries.length === 0) {
      // Every entry on this page was already recorded - assuming X
      // bookmarks don't get reordered behind us, everything further back
      // was covered by a previous run, so there's no need to page further.
      caughtUp = true;
      break;
    }
    paginationToken = nextToken;
  }

  await db
    .update(xConnectionsTable)
    .set({ backfillCursor: caughtUp ? null : paginationToken })
    .where(eq(xConnectionsTable.id, connection.id));

  addLogFields<"xConnectorWorker.run">({
    "x.pages_fetched": pagesFetched + 1,
    "x.items_new": totalNew,
    "x.bookmarks_created": totalCreated,
    "x.bookmarks_failed": totalFailed,
  });
  logger.info(
    `[xConnector][${jobId}] Synced connection ${connection.id} across ${pagesFetched + 1} page(s); imported ${totalNew}, created ${totalCreated}${totalFailed > 0 ? `, failed to create ${totalFailed}` : ""}${caughtUp ? "" : " (hit the per-run page cap, resuming next run)"}.`,
  );

  return "success";
}
