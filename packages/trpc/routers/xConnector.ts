import { experimental_trpcMiddleware } from "@trpc/server";
import { z } from "zod";

import serverConfig from "@karakeep/shared/config";
import { zXConnectionSchema } from "@karakeep/shared/types/xConnector";

import type { AuthedContext } from "../index";
import { router, sessionProcedure } from "../index";
import { actorFromContext } from "../lib/actor";
import { XConnectorService } from "../models/xConnector.service";

const xConnectorProcedure = sessionProcedure.use((opts) => {
  return opts.next({
    ctx: {
      ...opts.ctx,
      actor: actorFromContext(opts.ctx),
      xConnectorService: new XConnectorService(opts.ctx.db),
    },
  });
});

type XConnectorContext = AuthedContext & {
  actor: ReturnType<typeof actorFromContext>;
  xConnectorService: XConnectorService;
};

const ensureConnectionOwnership = experimental_trpcMiddleware<{
  ctx: XConnectorContext;
  input: { connectionId: string };
}>().create(async (opts) => {
  const connection = await opts.ctx.xConnectorService.get(
    opts.ctx.actor,
    opts.input.connectionId,
  );

  return opts.next({
    ctx: {
      ...opts.ctx,
      connection,
    },
  });
});

export const xConnectorAppRouter = router({
  isConfigured: sessionProcedure
    .output(z.object({ isConfigured: z.boolean() }))
    .query(() => {
      return { isConfigured: serverConfig.x.isConfigured };
    }),
  list: xConnectorProcedure
    .output(z.object({ connections: z.array(zXConnectionSchema) }))
    .query(async ({ ctx }) => {
      const connections = await ctx.xConnectorService.getAll(ctx.actor);
      return {
        connections: connections.map((c) => ({
          id: c.id,
          handle: c.handle,
          enabled: c.enabled,
          lastSyncedAt: c.lastSyncedAt,
          lastSyncStatus: c.lastSyncStatus,
          createdAt: c.createdAt,
        })),
      };
    }),
  disconnect: xConnectorProcedure
    .input(z.object({ connectionId: z.string() }))
    .use(ensureConnectionOwnership)
    .mutation(async ({ ctx }) => {
      await ctx.xConnectorService.disconnect(ctx.connection);
    }),
  syncNow: xConnectorProcedure
    .input(z.object({ connectionId: z.string() }))
    .use(ensureConnectionOwnership)
    .mutation(async ({ ctx }) => {
      await ctx.xConnectorService.triggerSyncNow(ctx.connection);
    }),
});
