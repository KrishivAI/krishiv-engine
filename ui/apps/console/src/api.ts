// SPDX-License-Identifier: Apache-2.0
// The token comes from the URL the server printed (`/?token=...`) once: the page trades it for an HttpOnly,
// SameSite=Strict session cookie (`POST /api/internal/session`) and removes it from the address bar. No script keeps
// the token, no request carries it in an address (the event stream sends the cookie), and a request that changes
// something carries the page's own `X-Krishiv-Csrf` header, which a page on another origin cannot add.

/** Opens the session from the token in the address, if any, and says whether the server accepts this browser. */
export async function initSession(): Promise<boolean> {
  const url = new URL(window.location.href);
  const fromUrl = url.searchParams.get("token");
  if (fromUrl) {
    url.searchParams.delete("token");
    history.replaceState(null, "", url.pathname + url.search + url.hash);
    const res = await fetch("/api/internal/session", {
      method: "POST",
      headers: { Authorization: `Bearer ${fromUrl}`, "X-Krishiv-Csrf": "1" },
    });
    return res.ok;
  }
  const res = await fetch("/api/internal/health", { headers: { "X-Krishiv-Csrf": "1" } });
  return res.ok;
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

/**
 * Whether a failed poll says that what is on screen may no longer be shown (signed out, refused, gone). After any
 * other failure (network, throttled, server error) a page keeps what it has loaded and says it is out of date.
 */
export function endsView(e: unknown): boolean {
  return e instanceof ApiError && [401, 403, 404].includes(e.status);
}

export const UNREACHABLE = "Krishiv is not answering. Check that it is still running, then try again.";
export const SIGNED_OUT =
  "This browser is no longer signed in (a restarted server has a new token). Open the address with the token again.";

export async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  // `fetch` rejects only when no answer came; the browser's own words ("Failed to fetch") name nothing.
  const res = await fetch(path, { ...init, headers: { ...(init.headers as Record<string, string>), "X-Krishiv-Csrf": "1" } }).catch(() => {
    throw new ApiError(0, "unreachable", UNREACHABLE);
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    // An embedded view's credential is its link, not a session: it keeps the server's own words.
    const signedOut = res.status === 401 && !new URLSearchParams(window.location.search).has("embed");
    throw new ApiError(res.status, body.error ?? "error", signedOut ? SIGNED_OUT : (body.message ?? `HTTP ${res.status}`));
  }
  return body as T;
}

export type * from "@krishiv/ui/data/types";
