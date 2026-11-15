/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: The providers' registry, which lists every sign-in record, each provider folder's and each row's, and composes the builtin site table from each
 * provider's site rows and the rows table.
 */
import type { BuiltinDomainConfig, SignIn } from "../types/index.ts";
import { SIGN_IN_ROWS } from "./signIns.ts";
import { SITE_ROWS } from "./sites.ts";
import { coxSignIn } from "./cox/signIn.ts";
import { coxSites } from "./cox/sites.ts";
import { directvSignIn } from "./directv/signIn.ts";
import { directvSites } from "./directv/sites.ts";
import { fiosSignIn } from "./fios/signIn.ts";
import { fiosSites } from "./fios/sites.ts";
import { foxSignIn } from "./foxone/signIn.ts";
import { foxSites } from "./foxone/sites.ts";
import { hboSignIn } from "./hbomax/signIn.ts";
import { hboSites } from "./hbomax/sites.ts";
import { huluSignIn } from "./hulu/signIn.ts";
import { huluSites } from "./hulu/sites.ts";
import { slingSignIn } from "./sling/signIn.ts";
import { slingSites } from "./sling/sites.ts";
import { spectrumSignIn } from "./spectrum/signIn.ts";
import { spectrumSites } from "./spectrum/sites.ts";
import { xfinitySignIn } from "./xfinity/signIn.ts";
import { xfinitySites } from "./xfinity/sites.ts";
import { yttvSignIn } from "./yttv/signIn.ts";
import { yttvSites } from "./yttv/sites.ts";

/* The registry holds declarations alone. It imports the types and the declaration files beside it, never a tuning module, so the configuration layer and the
 * routes read what it holds without reaching the browser code a tuning module imports.
 */

/**
 * Composes the builtin site table from its sources, in code-point order of domain, so every walk of the table meets its rows in one order whichever source
 * declares each. A domain has one declaration, so a domain more than one source declares throws at import, naming the domain, rather than a later row
 * replacing an earlier one unseen.
 * @param sources - The rows table and each provider's site rows.
 * @returns The builtin site table.
 */
function composeSiteTable(sources: readonly Readonly<Record<string, BuiltinDomainConfig>>[]): Record<string, BuiltinDomainConfig> {

  const table: Record<string, BuiltinDomainConfig> = {};

  for(const [ domain, row ] of sources.flatMap((source) => Object.entries(source)).toSorted(([left], [right]) => ((left < right) ? -1 : 1))) {

    if(Object.hasOwn(table, domain)) {

      throw new Error("The site row for " + domain + " is declared twice.");
    }

    table[domain] = row;
  }

  return table;
}

/* This mapping associates domain keys with site profiles, service display names, and service list tags. Most keys are concise second-level domains
 * (e.g., "nbc.com", "foodnetwork.com") matching the output of extractDomain(). Keys can also be full hostnames (e.g., "tv.youtube.com") for subdomain-specific
 * overrides - domain resolution in config/profiles.ts tries the full hostname first, then falls back to the concise domain, so "tv.youtube.com" takes precedence over
 * "youtube.com" when the URL matches.
 *
 * Domains without a profile entry will use DEFAULT_SITE_PROFILE, which works for most standard video players. Domains with no service field configured, or with
 * no entry in this map at all, will display the concise domain string (e.g., a hypothetical "example.com") in the UI. Entries with a serviceTag participate in
 * the service list system - channels whose canonical URL maps to a tagged domain are identified as belonging to that subscription service rather than being
 * tagged as "direct" (free network sites).
 *
 * An entry with a profilePicker declares the site's "who's watching" screen, which the profile picker pass in browser/profilePicker.ts answers. Only a builtin
 * entry carries one, because it names selectors on the site's own markup, which is why this table is typed as BuiltinDomainConfig rather than DomainConfig.
 */
export const DOMAIN_CONFIG: Record<string, BuiltinDomainConfig> = composeSiteTable([ SITE_ROWS, coxSites, directvSites, fiosSites, foxSites, hboSites, huluSites,
  slingSites, spectrumSites, xfinitySites, yttvSites ]);

// Every sign-in record: each one a provider's folder declares, in the order the channel selection coordinator lists the providers, then each row of the
// sign-in rows table, in its order. The list is fixed at import, so a record read from it holds for the life of the process.
export const SIGN_INS: readonly SignIn[] = [
  coxSignIn, directvSignIn, fiosSignIn, foxSignIn, hboSignIn, huluSignIn, slingSignIn, spectrumSignIn, xfinitySignIn, yttvSignIn, ...SIGN_IN_ROWS
];

// The records by the state key each files its state under, derived once from the list, so a state key's read costs one lookup and answers in the list's order.
const signInsByStateKey: ReadonlyMap<string, readonly SignIn[]> = Map.groupBy(SIGN_INS, (signIn) => signIn.stateKey);

/**
 * Looks up a sign-in record by its id, for the paths that start from a service's id with no tuning module in hand.
 * @param id - The record's id (e.g., "hulu", "foxone").
 * @returns The record, or undefined when no record holds the id.
 */
export function getSignIn(id: string): SignIn | undefined {

  return SIGN_INS.find((signIn) => signIn.id === id);
}

/**
 * Answers every sign-in record whose state key is the one given, for the paths that start from a state key, such as a needs-login mark's domain, whether a
 * provider's folder or a row declares each record.
 * @param stateKey - The state key (e.g., "hulu.com", "disneyplus.com").
 * @returns The records in the list's order, the index's own list and so read-only, empty when no record holds the key.
 */
export function getSignInsForStateKey(stateKey: string): readonly SignIn[] {

  return signInsByStateKey.get(stateKey) ?? [];
}
