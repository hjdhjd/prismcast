/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInHealth.helpers.ts: Test-only helpers naming the subjects a row's sign-in state stands under.
 */

import type { SignInSubject } from "../../../types/index.ts";

/**
 * Names a site's sign-in subject, the subject a site no sign-in record holds keeps its state under. The rows' domains are hosts no record holds.
 * @param domain - The site's registrable domain.
 * @returns The site's subject.
 */
export function site(domain: string): SignInSubject {

  return { domain, kind: "site" };
}

/**
 * Names a sign-in record's subject by its id, the subject a record keeps its state under. The store reads a subject's id as given, so a row names any id.
 * @param id - The record's id.
 * @returns The record's subject.
 */
export function signInOf(id: string): SignInSubject {

  return { id, kind: "signIn" };
}
