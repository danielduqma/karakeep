import { NextRequest, NextResponse } from "next/server";
import { createContextFromRequest } from "@/server/api/client";
import { z } from "zod";

import { exchangeCodeForToken, getXCurrentUser } from "@karakeep/shared-server";
import serverConfig from "@karakeep/shared/config";
import logger from "@karakeep/shared/logger";
import { verifySignedToken } from "@karakeep/shared/signedTokens";

import { XConnectorService } from "@karakeep/trpc/models/xConnector.service";

export const dynamic = "force-dynamic";

const zOAuthState = z.object({
  userId: z.string(),
  codeVerifier: z.string(),
});

export async function GET(request: NextRequest) {
  const ctx = await createContextFromRequest(request);
  if (!ctx.user) {
    return Response.json({ error: "Unauthorized" }, { status: 401 });
  }
  if (!serverConfig.x.isConfigured) {
    return Response.json(
      { error: "The X connector is not configured on this server" },
      { status: 412 },
    );
  }

  const params = request.nextUrl.searchParams;
  const oauthError = params.get("error");
  if (oauthError) {
    return Response.json(
      { error: `X denied the authorization request: ${oauthError}` },
      { status: 400 },
    );
  }

  const code = params.get("code");
  const state = params.get("state");
  if (!code || !state) {
    return Response.json({ error: "Missing code or state" }, { status: 400 });
  }

  const statePayload = verifySignedToken(
    state,
    serverConfig.signingSecret(),
    zOAuthState,
  );
  if (!statePayload || statePayload.userId !== ctx.user.id) {
    return Response.json(
      { error: "Invalid or expired OAuth state" },
      { status: 400 },
    );
  }

  try {
    const tokenResponse = await exchangeCodeForToken({
      clientId: serverConfig.x.clientId!,
      clientSecret: serverConfig.x.clientSecret!,
      redirectUri: serverConfig.x.redirectUri,
      code,
      codeVerifier: statePayload.codeVerifier,
    });

    const xUser = await getXCurrentUser(tokenResponse.accessToken);

    await new XConnectorService(ctx.db).connectFromOAuth(ctx.user.id, {
      xUserId: xUser.id,
      handle: xUser.username,
      accessToken: tokenResponse.accessToken,
      refreshToken: tokenResponse.refreshToken,
      accessTokenExpiresAt: tokenResponse.expiresAt,
      scope: tokenResponse.scope,
    });
  } catch (e) {
    logger.error(`[x-connector] OAuth callback failed: ${e}`);
    return Response.json(
      { error: "Failed to complete the X connection. Please try again." },
      { status: 502 },
    );
  }

  // Not request.url: behind Traefik that can resolve to the container's
  // internal bind address instead of the public domain.
  return NextResponse.redirect(
    new URL("/settings/x-connector", serverConfig.publicUrl),
  );
}
