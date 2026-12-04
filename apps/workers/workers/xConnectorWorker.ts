import { and, eq, inArray } from "drizzle-orm";
import cron from "node-cron";

import type { ZXBookmarkSyncRequest } from "@karakeep/shared-server";
import { db } from "@karakeep/db";
import {
  xBookmarkFoldersTable,
  xBookmarkImportsTable,
  xConnectionsTable,
} from "@karakeep/db/schema";
import {
  addLogFields,
  listXBookmarkFolders,
  listXBookmarksInFolder,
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
type ImpersonatingTRPCClient = Awaited<
  ReturnType<typeof buildImpersonatingTRPCClient>
>;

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

  const folderStats = await syncBookmarkFolders(
    connection,
    accessToken,
    trpcClient,
    jobId,
  );
  addLogFields<"xConnectorWorker.run">({
    "x.folders_processed": folderStats.foldersProcessed,
    "x.items_categorized": folderStats.itemsCategorized,
  });

  return "success";
}

/**
 * Mirrors the user's X Bookmark Folders as Karakeep lists and files each
 * bookmark we know about into the list(s) matching its current X folder(s).
 *
 * X's folder API is append-only-friendly but not removal-friendly: both
 * `GET .../bookmarks/folders` (max 20 folders) and
 * `GET .../bookmarks?bookmark_folder_id=:id` (max 20 items per folder, not
 * paginable despite documenting a token) are hard-capped with no way to see
 * past the cap. Because of that, this only ever *adds* a bookmark to a folder's list
 * - it never removes one, since "missing from a capped 20-item snapshot"
 * is indistinguishable from "moved out of the folder" vs. "still in the
 * folder but pushed out of view by newer saves." A bookmark moved between X
 * folders will end up listed under both the old and new one in Karakeep.
 */
async function syncBookmarkFolders(
  connection: typeof xConnectionsTable.$inferSelect,
  accessToken: string,
  trpcClient: ImpersonatingTRPCClient,
  jobId: string,
): Promise<{ foldersProcessed: number; itemsCategorized: number }> {
  let folders;
  try {
    folders = await listXBookmarkFolders({
      accessToken,
      xUserId: connection.xUserId,
    });
  } catch (error) {
    logger.warn(
      `[xConnector][${jobId}] Failed to list X bookmark folders for connection ${connection.id}: ${error}`,
    );
    return { foldersProcessed: 0, itemsCategorized: 0 };
  }

  if (folders.length === 0) {
    return { foldersProcessed: 0, itemsCategorized: 0 };
  }
  if (folders.length >= 20) {
    logger.warn(
      `[xConnector][${jobId}] Connection ${connection.id} has ${folders.length} X bookmark folders - the X API itself caps this list at 20, so some folders may be invisible to this sync.`,
    );
  }

  const existingFolderRows = await db.query.xBookmarkFoldersTable.findMany({
    where: eq(xBookmarkFoldersTable.connectionId, connection.id),
  });

  let itemsCategorized = 0;

  for (const folder of folders) {
    let folderRow = existingFolderRows.find((r) => r.xFolderId === folder.id);
    try {
      if (!folderRow) {
        const list = await trpcClient.lists.create({
          name: folder.name,
          icon: "🐦",
          type: "manual",
        });
        [folderRow] = await db
          .insert(xBookmarkFoldersTable)
          .values({
            connectionId: connection.id,
            xFolderId: folder.id,
            name: folder.name,
            karakeepListId: list.id,
          })
          .returning();
      } else if (folderRow.name !== folder.name) {
        await trpcClient.lists.edit({
          listId: folderRow.karakeepListId,
          name: folder.name,
        });
        await db
          .update(xBookmarkFoldersTable)
          .set({ name: folder.name })
          .where(eq(xBookmarkFoldersTable.id, folderRow.id));
      }
    } catch (error) {
      logger.warn(
        `[xConnector][${jobId}] Failed to ensure a Karakeep list for X folder "${folder.name}" (${folder.id}), connection ${connection.id}: ${error}`,
      );
      continue;
    }

    let entryIds: string[];
    try {
      entryIds = await listXBookmarksInFolder({
        accessToken,
        xUserId: connection.xUserId,
        folderId: folder.id,
      });
    } catch (error) {
      logger.warn(
        `[xConnector][${jobId}] Failed to list bookmarks in X folder "${folder.name}" (${folder.id}), connection ${connection.id}: ${error}`,
      );
      continue;
    }
    if (entryIds.length === 0) {
      continue;
    }

    const mappings = await db.query.xBookmarkImportsTable.findMany({
      where: and(
        eq(xBookmarkImportsTable.connectionId, connection.id),
        inArray(xBookmarkImportsTable.entryId, entryIds),
      ),
    });

    for (const mapping of mappings) {
      if (!mapping.bookmarkId) {
        continue;
      }
      try {
        await trpcClient.lists.addToList({
          listId: folderRow.karakeepListId,
          bookmarkId: mapping.bookmarkId,
        });
        itemsCategorized++;
      } catch {
        // Already in the list (the common case on every run after the
        // first) or some other non-fatal reason - this is re-checked every
        // run, so it's fine to just move on.
      }
    }
  }

  return { foldersProcessed: folders.length, itemsCategorized };
}
