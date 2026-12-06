/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.shared.ts: The login routes' bodies as the page sends them, which the login routes read untrusted and the page's login client and Service Setup's login
 * step post, and the login status route's answer as it crosses the wire, which the login routes send and the page's login client reads.
 */

import type { Nullable } from "../../types/common.shared.ts";

/**
 * What a login start posts: the channel, the service or the address the login opens at. The route reads the first of them present, in that order, and the page
 * names a service or an address.
 */
export interface LoginStartBody {

  // The channel key to log in to (e.g., "nbc", "cnn"), whose first source's page the login opens.
  readonly channel?: string;

  // The service tag to log in to (e.g., "fios", "hulu"), whose page the server chooses.
  readonly service?: string;

  // The address to open for the login.
  readonly url?: string;
}

/**
 * What a login alert's dismissal posts: the service whose row it dismisses, or the domain of a site no provider owns, which the route reads when no service is
 * named.
 */
export interface LoginDismissBody {

  // The domain of a site no provider owns whose login alert row to dismiss (e.g., "example.com").
  readonly domain?: string;

  // The service tag whose login alert row to dismiss (e.g., "fios"), the id of its sign-in record.
  readonly service?: string;
}

/**
 * The login status's answer: whether login mode is active, with the time it started and the page it opened while it is.
 */
export interface LoginModeStatus {

  // Whether login mode is active.
  readonly active: boolean;

  // When login mode started, in milliseconds since the epoch, or null while it is not active.
  readonly startTime: Nullable<number>;

  // The page login mode opened, or null while it is not active.
  readonly url: Nullable<string>;
}
