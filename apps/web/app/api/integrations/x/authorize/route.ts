import { NextRequest, NextResponse } from "next/server";
import { createContextFromRequest } from "@/server/api/client";

import { buildAuthorizeUrl, generatePkcePair } from "@karakeep/shared-server";
import serverConfig from "@karakeep/shared/config";
import { createSignedToken } from "@karakeep/shared/signedTokens";

export const dynamic = "force-dynamic";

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

  const { codeVerifier, codeChallenge } = generatePkcePair();
  // The OAuth `state` round-trips through X unchanged, so it doubles as
  // storage for the PKCE verifier - no server-side session/table needed.
  const state = createSignedToken(
    { userId: ctx.user.id, codeVerifier },
    serverConfig.signingSecret(),
    Date.now() + 10 * 60 * 1000,
  );

  const authorizeUrl = buildAuthorizeUrl({
    clientId: serverConfig.x.clientId!,
    redirectUri: serverConfig.x.redirectUri,
    state,
    codeChallenge,
  });

  return NextResponse.redirect(authorizeUrl);
}
