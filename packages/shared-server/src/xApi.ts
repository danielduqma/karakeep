import { randomBytes, createHash } from "node:crypto";

const X_AUTHORIZE_URL = "https://x.com/i/oauth2/authorize";
const X_TOKEN_URL = "https://api.x.com/2/oauth2/token";
const X_API_BASE = "https://api.x.com/2";

export const X_OAUTH_SCOPES = [
  "bookmark.read",
  "bookmark.write",
  "tweet.read",
  "users.read",
  "offline.access",
].join(" ");

export interface XTokenResponse {
  accessToken: string;
  refreshToken: string;
  expiresAt: Date;
  scope: string;
}

function base64UrlEncode(input: Buffer): string {
  return input
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/, "");
}

export function generatePkcePair(): {
  codeVerifier: string;
  codeChallenge: string;
} {
  const codeVerifier = base64UrlEncode(randomBytes(32));
  const codeChallenge = base64UrlEncode(
    createHash("sha256").update(codeVerifier).digest(),
  );
  return { codeVerifier, codeChallenge };
}

export function buildAuthorizeUrl(opts: {
  clientId: string;
  redirectUri: string;
  state: string;
  codeChallenge: string;
}): string {
  const url = new URL(X_AUTHORIZE_URL);
  url.searchParams.set("response_type", "code");
  url.searchParams.set("client_id", opts.clientId);
  url.searchParams.set("redirect_uri", opts.redirectUri);
  url.searchParams.set("scope", X_OAUTH_SCOPES);
  url.searchParams.set("state", opts.state);
  url.searchParams.set("code_challenge", opts.codeChallenge);
  url.searchParams.set("code_challenge_method", "S256");
  return url.toString();
}

async function parseTokenResponse(response: Response): Promise<XTokenResponse> {
  if (!response.ok) {
    const body = await response.text();
    throw new Error(
      `X OAuth token request failed with status ${response.status}: ${body}`,
    );
  }
  const json = (await response.json()) as {
    access_token: string;
    refresh_token: string;
    expires_in: number;
    scope: string;
  };
  return {
    accessToken: json.access_token,
    refreshToken: json.refresh_token,
    expiresAt: new Date(Date.now() + json.expires_in * 1000),
    scope: json.scope,
  };
}

export async function exchangeCodeForToken(opts: {
  clientId: string;
  clientSecret: string;
  redirectUri: string;
  code: string;
  codeVerifier: string;
}): Promise<XTokenResponse> {
  const basicAuth = Buffer.from(
    `${opts.clientId}:${opts.clientSecret}`,
  ).toString("base64");
  const response = await fetch(X_TOKEN_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
      Authorization: `Basic ${basicAuth}`,
    },
    body: new URLSearchParams({
      grant_type: "authorization_code",
      code: opts.code,
      redirect_uri: opts.redirectUri,
      code_verifier: opts.codeVerifier,
    }),
  });
  return parseTokenResponse(response);
}

export async function refreshAccessToken(opts: {
  clientId: string;
  clientSecret: string;
  refreshToken: string;
}): Promise<XTokenResponse> {
  const basicAuth = Buffer.from(
    `${opts.clientId}:${opts.clientSecret}`,
  ).toString("base64");
  const response = await fetch(X_TOKEN_URL, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
      Authorization: `Basic ${basicAuth}`,
    },
    body: new URLSearchParams({
      grant_type: "refresh_token",
      refresh_token: opts.refreshToken,
    }),
  });
  return parseTokenResponse(response);
}

export async function getXCurrentUser(
  accessToken: string,
): Promise<{ id: string; username: string }> {
  const response = await fetch(`${X_API_BASE}/users/me`, {
    headers: { Authorization: `Bearer ${accessToken}` },
  });
  if (!response.ok) {
    throw new Error(
      `X API GET /users/me failed with status ${response.status}: ${await response.text()}`,
    );
  }
  const json = (await response.json()) as {
    data: { id: string; username: string };
  };
  return json.data;
}

export interface XBookmarkEntry {
  id: string;
  text: string;
  authorUsername?: string;
}

export async function listXBookmarksPage(opts: {
  accessToken: string;
  xUserId: string;
  paginationToken?: string;
}): Promise<{ entries: XBookmarkEntry[]; nextToken?: string }> {
  const url = new URL(`${X_API_BASE}/users/${opts.xUserId}/bookmarks`);
  url.searchParams.set("max_results", "100");
  url.searchParams.set("tweet.fields", "author_id,text");
  url.searchParams.set("expansions", "author_id");
  url.searchParams.set("user.fields", "username");
  if (opts.paginationToken) {
    url.searchParams.set("pagination_token", opts.paginationToken);
  }
  const response = await fetch(url, {
    headers: { Authorization: `Bearer ${opts.accessToken}` },
  });
  if (!response.ok) {
    throw new Error(
      `X API GET /bookmarks failed with status ${response.status}: ${await response.text()}`,
    );
  }
  const json = (await response.json()) as {
    data?: { id: string; text: string; author_id?: string }[];
    includes?: { users?: { id: string; username: string }[] };
    meta?: { next_token?: string };
  };
  const usersById = new Map(
    (json.includes?.users ?? []).map((u) => [u.id, u.username]),
  );
  const entries = (json.data ?? []).map((t) => ({
    id: t.id,
    text: t.text,
    authorUsername: t.author_id ? usersById.get(t.author_id) : undefined,
  }));
  return { entries, nextToken: json.meta?.next_token };
}

/**
 * Removes a tweet from the connected account's X Bookmarks. Treats an
 * already-removed bookmark (X returns 404, or a 200 with bookmarked: false)
 * as success, so this is safe to call more than once for the same tweet.
 */
export async function deleteXBookmark(opts: {
  accessToken: string;
  xUserId: string;
  tweetId: string;
}): Promise<void> {
  const response = await fetch(
    `${X_API_BASE}/users/${opts.xUserId}/bookmarks/${opts.tweetId}`,
    {
      method: "DELETE",
      headers: { Authorization: `Bearer ${opts.accessToken}` },
    },
  );
  if (!response.ok && response.status !== 404) {
    throw new Error(
      `X API DELETE /bookmarks/${opts.tweetId} failed with status ${response.status}: ${await response.text()}`,
    );
  }
}

export interface XBookmarkFolder {
  id: string;
  name: string;
}

/**
 * X hard-caps this at 20 folders regardless of any paging attempt - there's
 * no documented or working way to see more, so this is the complete,
 * authoritative list as far as the API will tell us.
 */
export async function listXBookmarkFolders(opts: {
  accessToken: string;
  xUserId: string;
}): Promise<XBookmarkFolder[]> {
  const response = await fetch(
    `${X_API_BASE}/users/${opts.xUserId}/bookmarks/folders`,
    { headers: { Authorization: `Bearer ${opts.accessToken}` } },
  );
  if (!response.ok) {
    throw new Error(
      `X API GET /bookmarks/folders failed with status ${response.status}: ${await response.text()}`,
    );
  }
  const json = (await response.json()) as {
    data?: { id: string; name: string }[];
  };
  return json.data ?? [];
}

/**
 * X has no dedicated endpoint for a single folder's contents - filtering by
 * folder is done via the regular bookmarks endpoint's `bookmark_folder_id`
 * query param. That filtered view is still hard-capped at the 20 most
 * recently added bookmarks and doesn't honor pagination_token despite
 * documenting it - so for a folder with more than 20 items, this is a
 * snapshot of the newest 20, not the complete contents. There's no way
 * around this short of X fixing it.
 */
export async function listXBookmarksInFolder(opts: {
  accessToken: string;
  xUserId: string;
  folderId: string;
}): Promise<string[]> {
  const url = new URL(`${X_API_BASE}/users/${opts.xUserId}/bookmarks`);
  url.searchParams.set("max_results", "100");
  url.searchParams.set("bookmark_folder_id", opts.folderId);
  const response = await fetch(url, {
    headers: { Authorization: `Bearer ${opts.accessToken}` },
  });
  if (!response.ok) {
    throw new Error(
      `X API GET /bookmarks?bookmark_folder_id=${opts.folderId} failed with status ${response.status}: ${await response.text()}`,
    );
  }
  const json = (await response.json()) as { data?: { id: string }[] };
  return (json.data ?? []).map((d) => d.id);
}
