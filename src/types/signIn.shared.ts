/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.shared.ts: The sign-in types the server and the page read.
 */

/**
 * What a reading of a sign-in's state says of its login: confirmed when the login reads live, logged out when the page reads as the login page, as a page asking
 * a person for something besides a login or as signed out by the controls it shows, and unconfirmed when what was read says neither, which leaves the state as it
 * stands. Each source of sign-in state gives one, at the moment it reads its page: the guide read, confirmed for a walk with channels its provider's validator,
 * when it has one, accepts, logged out at the login wall, unconfirmed for a consent overlay or a page that explains nothing, and for a walk the validator
 * rejects what one read of its page decides by a site's page reading's rule, save that a page showing it signed out answers unconfirmed for a sign-in whose
 * state holds no entry; a tune's wall, logged out; the session renewal, confirmed for a renewal or a current session and logged out for a session its own site reads as
 * signed out; an automatic login, logged out where it stops on a page its sign-in record declares as asking a person for something besides a login; and a
 * reading of a site's own page, logged out at a login or declared ask address or by its signed-out controls or its record's declared signed-out markers alone,
 * confirmed by its signed-in controls or its record's declared signed-in markers alone, and unconfirmed otherwise. The source gives the verdict, so a flag that
 * stands reads apart from one the reading marked again, and a login check answers unconfirmed as well for a walk that failed, its re-attempt's included, a wait
 * for another page of its service that ran out, or no browser to read with.
 */
export type LoginVerdict = "confirmed" | "loggedOut" | "unconfirmed";
