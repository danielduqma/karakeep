import { eq } from "drizzle-orm";

import { db } from "@karakeep/db";
import { xConnectionsTable } from "@karakeep/db/schema";
import {
  deleteXBookmark,
  refreshAccessToken,
  XBookmarkDeleteQueue,
  ZXBookmarkDeleteRequest,
} from "@karakeep/shared-server";
import serverConfig from "@karakeep/shared/config";
import logger from "@karakeep/shared/logger";
import { DequeuedJob, getQueueClient } from "@karakeep/shared/queueing";

import { workerStatsCounter } from "../metrics";
import { withWorkerEventLog, withWorkerTracing } from "../workerTracing";

export class XBookmarkDeleteWorker {
  static async build() {
    logger.info("Starting X bookmark delete worker ...");
    const worker =
      (await getQueueClient())!.createRunner<ZXBookmarkDeleteRequest>(
        XBookmarkDeleteQueue,
        {
          run: withWorkerTracing(
            "xBookmarkDeleteWorker.run",
            withWorkerEventLog("xBookmarkDeleteWorker.run", run),
          ),
          onComplete: async (job) => {
            workerStatsCounter.labels("x_bookmark_delete", "completed").inc();
            logger.info(`[xBookmarkDelete][${job.id}] Completed successfully`);
          },
          onError: async (job) => {
            workerStatsCounter.labels("x_bookmark_delete", "failed").inc();
            if (job.numRetriesLeft == 0) {
              workerStatsCounter
                .labels("x_bookmark_delete", "failed_permanent")
                .inc();
            }
            logger.error(
              `[xBookmarkDelete][${job.id}] Delete job failed: ${job.error}\n${job.error.stack}`,
            );
          },
        },
        {
          concurrency: 1,
          pollIntervalMs: 1000,
          timeoutSecs: 30,
        },
      );

    return worker;
  }
}

async function run(req: DequeuedJob<ZXBookmarkDeleteRequest>) {
  const jobId = req.id;
  const { connectionId, entryId } = req.data;

  const connection = await db.query.xConnectionsTable.findFirst({
    where: eq(xConnectionsTable.id, connectionId),
  });
  if (!connection) {
    logger.info(
      `[xBookmarkDelete][${jobId}] Connection ${connectionId} no longer exists, skipping delete of ${entryId}.`,
    );
    return;
  }

  let accessToken = connection.accessToken;
  if (connection.accessTokenExpiresAt.getTime() < Date.now() + 60_000) {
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
  }

  // deleteXBookmark treats an already-removed bookmark as success, so
  // retries (and a racing webhook-triggered delivery) are harmless.
  await deleteXBookmark({
    accessToken,
    xUserId: connection.xUserId,
    tweetId: entryId,
  });
  logger.info(
    `[xBookmarkDelete][${jobId}] Removed X bookmark ${entryId} for connection ${connectionId}.`,
  );
}
