/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInState.ts: Sign-in state reading for PrismCast, and the one writer every source's verdict goes through.
 */
import { markDomainAuth, markDomainAuthRequired } from "../config/health.ts";
import type { SignInReading } from "../types/index.ts";
import { assertNever } from "../utils/index.ts";

/* Reading a sign-in's state is one job with several sources, the ones LoginVerdict names, each reading a page at a moment of its own. Every source hands what it
 * read to recordSignInVerdict, the one writer that marks a sign-in's entry in the health store from a verdict, so what a verdict writes is decided in one place and
 * no source marks the entry around it. A confirmed verdict marks the entry verified, a logged-out one marks it needing login with the ask of the page that raised
 * it, and an unconfirmed one writes nothing, so whatever stands stays. The entry is the one filed under the sign-in's state key: a sign-in record's state key, or
 * the registrable domain of a site no record holds.
 *
 * What reaches the entry otherwise is no verdict. A person's own acts clear a flag as acts: the dismissal of a login alert row, and the close of the login window
 * of a site no record holds. A play keeps its verified mark through the store's play verb, which records the played result beside it in one event.
 */

/**
 * Records what a source read of a sign-in's state under the key the state is filed under. A confirmed verdict marks the entry verified, a logged-out one marks it
 * needing login, carrying the ask of the page that raised it when that page asked for something besides a login, and an unconfirmed one writes nothing. Each mark
 * replaces the entry whole and emits its one health event, as the store's marks do.
 * @param key - The state key the sign-in's entry is filed under: a sign-in record's state key, or the registrable domain of a site no record holds.
 * @param reading - What the source read: its verdict, and for a logged-out verdict the ask of the page that raised it.
 */
export function recordSignInVerdict(key: string, reading: SignInReading): void {

  switch(reading.verdict) {

    case "confirmed": {

      markDomainAuth(key);

      break;
    }

    case "loggedOut": {

      markDomainAuthRequired(key, reading.ask);

      break;
    }

    case "unconfirmed": {

      break;
    }

    default: {

      assertNever(reading);
    }
  }
}
